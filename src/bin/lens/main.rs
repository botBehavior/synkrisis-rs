//! Synkrisis: every copy of a thing you have, held against each other.
#![cfg_attr(windows, windows_subsystem = "windows")]
mod stage;

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use anyhow::Result;
use clap::Parser;
use iced::{
    Center, Color, Element, Fill, Font, Subscription, Task, Theme,
    widget::{button, column, container, row, scrollable, space, text, text_input},
};
use stage::{Look, Rack, Stage, Texture};
use synkrisis::{
    artifact::{self, Artifact, AxisFile, Comparison, Lane, Span, Verdict, Watch, bytes, exact},
    control, index, runs,
};

const GROUND: Color = Color::from_rgb(0.035, 0.037, 0.043);
const INK: Color = Color::from_rgb(0.93, 0.93, 0.92);
const SOFT: Color = Color::from_rgb(0.60, 0.61, 0.64);
const CONFLICT: Color = Color::from_rgb(1.0, 0.42, 0.45);
const LABELS: f32 = 168.;
const NOTES: f32 = 268.;
const BAR: &str = "bar";

#[derive(Parser)]
#[command(version, about = "Compare every copy of an artifact")]
struct Arguments {
    #[arg(long, env = "SYNKRISIS_STATE_DIR")]
    state_dir: Option<PathBuf>,
    /// Open this on start: a name, folder, .torrent, magnet or info hash.
    what: Option<String>,
}

#[derive(Clone)]
struct Item {
    artifact: Artifact,
    comparison: Comparison,
    texture: Texture,
}

impl Item {
    fn new(state: &Path, artifact: Artifact) -> Self {
        let comparison = artifact.compare(&artifact.recall(state));
        Self {
            texture: Texture::new(&comparison),
            artifact,
            comparison,
        }
    }
    fn title(&self) -> &str {
        &self.artifact.name
    }
}

impl std::fmt::Debug for Item {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.artifact.name)
    }
}

/// A transfer in flight, drawn the same way as everything else.
struct Moving {
    name: String,
    comparison: Comparison,
    rate: u64,
    have: u64,
}

struct Reading {
    index: usize,
    done: Arc<AtomicU64>,
    total: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
    began: Instant,
}

struct Lens {
    state: PathBuf,
    items: Vec<Item>,
    moving: Vec<Moving>,
    open: Option<usize>,
    bar: String,
    loaded: bool,
    start: Option<String>,
    reading: Option<Reading>,
    asking: Option<usize>,
    trouble: Vec<String>,
    hover: Option<f32>,
    /// The file the axis is showing, or the whole artifact.
    zoom: Option<usize>,
    view: (f64, f64),
    from: (f64, f64),
    zoomed: Instant,
    opened: Instant,
    revealed: Instant,
    now: Instant,
}

#[derive(Debug, Clone)]
enum Message {
    Loaded(Result<Vec<Item>, String>),
    Bar(String),
    Submit,
    Opened(Result<(Vec<Item>, usize), String>),
    Open(usize),
    Close,
    Read,
    StopReading,
    ReadDone(usize, Result<Item, String>),
    Ask,
    Asked(usize, Item, Vec<String>),
    Hover(Option<f32>),
    Zoom(Option<usize>),
    Visit(String),
    Tick,
    Frame(Instant),
}

fn main() -> Result<()> {
    let arguments = Arguments::parse();
    let state = match arguments.state_dir {
        Some(state) => state,
        None => control::default_state_dir()?,
    };
    let what = arguments.what;
    iced::application(
        move || {
            let now = Instant::now();
            let lens = Lens {
                state: state.clone(),
                items: vec![],
                moving: vec![],
                open: None,
                bar: String::new(),
                loaded: false,
                start: what.clone(),
                reading: None,
                asking: None,
                trouble: vec![],
                hover: None,
                zoom: None,
                view: (0., 1.),
                from: (0., 1.),
                zoomed: now,
                opened: now,
                revealed: now,
                now,
            };
            let load = lens.load();
            (
                lens,
                Task::batch([load, iced::widget::operation::focus(BAR)]),
            )
        },
        Lens::update,
        Lens::view,
    )
    .title(
        |lens: &Lens| match lens.open.and_then(|i| lens.items.get(i)) {
            Some(item) => format!("{} · Synkrisis", item.title()),
            None => "Synkrisis".into(),
        },
    )
    .theme(Theme::custom(
        "Synkrisis",
        iced::theme::Palette {
            background: GROUND,
            text: INK,
            primary: INK,
            success: INK,
            warning: INK,
            danger: CONFLICT,
        },
    ))
    .default_font(Font::with_name("Adwaita Sans"))
    .window(iced::window::Settings {
        size: iced::Size::new(1240., 840.),
        min_size: Some(iced::Size::new(340., 420.)),
        ..Default::default()
    })
    .subscription(Lens::subscription)
    .run()
    .map_err(|e| anyhow::anyhow!("window: {e}"))
}

fn background<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
    message: impl Fn(Result<T, String>) -> Message + Send + 'static,
) -> Task<Message> {
    Task::perform(
        async move {
            match tokio::task::spawn_blocking(work).await {
                Ok(result) => result.map_err(|e| format!("{e:#}")),
                Err(e) => Err(format!("{e}")),
            }
        },
        message,
    )
}

fn ease(t: f32) -> f32 {
    1. - (1. - t.clamp(0., 1.)).powi(3)
}

/// Transfers in flight, from the status files every Synkrisis process already writes.
fn moving(state: &Path) -> Vec<Moving> {
    runs::list(state)
        .unwrap_or_default()
        .into_iter()
        .filter(|l| !l.run.finished && !l.interrupted && !l.run.name.starts_with("seed:"))
        .map(|listed| {
            let mut total = 0;
            let mut files = Vec::new();
            let mut spans = Vec::new();
            for job in &listed.run.jobs {
                let size = job.total.unwrap_or(job.bytes);
                let start = total;
                total += size;
                files.push(AxisFile {
                    path: job
                        .destination
                        .file_name()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .into_owned(),
                    start,
                    size,
                });
                match job.piece_map.as_ref().filter(|m| m.valid()) {
                    Some(map) if job.state != runs::State::Done => {
                        for (i, &have) in map.local.iter().enumerate() {
                            let bounds = map.bounds(i);
                            let at = |p: u32| start + (p as u64 * map.piece_bytes).min(size);
                            spans.push(Span {
                                start: at(bounds.start),
                                end: at(bounds.end),
                                verdict: if have > 0 {
                                    Verdict::SizeOnly
                                } else {
                                    Verdict::Missing
                                },
                            });
                        }
                    }
                    // Without a map only the amount is known, so draw it as an amount.
                    _ => {
                        let have = start + job.bytes.min(size);
                        for (start, end, verdict) in [
                            (start, have, Verdict::SizeOnly),
                            (have, start + size, Verdict::Missing),
                        ] {
                            spans.push(Span {
                                start,
                                end,
                                verdict,
                            })
                        }
                    }
                }
            }
            Moving {
                name: listed.run.name.clone(),
                rate: listed.run.bytes_per_second(),
                have: listed.run.bytes(),
                comparison: Comparison {
                    files,
                    total,
                    lanes: vec![Lane {
                        copy: 0,
                        yours: true,
                        spans,
                        files: vec![],
                        note: String::new(),
                    }],
                    read: false,
                    unread: false,
                    elsewhere: (0, 0),
                    headline: String::new(),
                    texture: vec![],
                },
            }
        })
        .collect()
}

impl Lens {
    fn load(&self) -> Task<Message> {
        let state = self.state.clone();
        background(
            move || {
                Ok(artifact::list(&state)?
                    .into_iter()
                    .map(|a| Item::new(&state, a))
                    .collect())
            },
            Message::Loaded,
        )
    }

    fn subscription(&self) -> Subscription<Message> {
        let mut all = vec![
            // Every tick costs a redraw, so look often only while something is moving.
            iced::time::every(Duration::from_millis(if self.moving.is_empty() {
                3000
            } else {
                500
            }))
            .map(|_| Message::Tick),
            // Heard even while the bar has focus, which would otherwise swallow it.
            iced::event::listen_with(|event, _, _| match event {
                iced::Event::Keyboard(iced::keyboard::Event::KeyPressed {
                    key: iced::keyboard::Key::Named(iced::keyboard::key::Named::Escape),
                    ..
                }) => Some(Message::Close),
                _ => None,
            }),
        ];
        // Frames are only requested while something is actually moving.
        if self.animating() {
            all.push(iced::window::frames().map(Message::Frame))
        }
        Subscription::batch(all)
    }

    fn animating(&self) -> bool {
        self.reading.is_some()
            || self.opened.elapsed() < Duration::from_millis(700)
            || self.revealed.elapsed() < Duration::from_millis(1700)
            || self.zoomed.elapsed() < Duration::from_millis(500)
    }

    fn since(&self, start: Instant, millis: f32) -> f32 {
        self.now.saturating_duration_since(start).as_secs_f32() * 1000. / millis
    }

    fn save(&self) -> Task<Message> {
        let state = self.state.clone();
        let all: Vec<Artifact> = self.items.iter().map(|i| i.artifact.clone()).collect();
        background(
            move || artifact::save(&state, &all),
            |r| Message::Hover(r.err().and(None)),
        )
    }

    fn show(&mut self, index: usize) {
        let now = Instant::now();
        self.open = Some(index);
        self.zoom = None;
        self.hover = None;
        self.trouble.clear();
        self.view = (0., self.items[index].comparison.total.max(1) as f64);
        self.from = self.view;
        self.now = now;
        self.opened = now;
        self.revealed = now;
    }

    fn update(&mut self, message: Message) -> Task<Message> {
        match message {
            Message::Loaded(result) => {
                self.loaded = true;
                match result {
                    Ok(items) => self.items = items,
                    Err(e) => self.trouble = vec![e],
                }
                self.revealed = Instant::now();
                if let Some(what) = self.start.take() {
                    self.bar = what;
                    return self.update(Message::Submit);
                }
            }
            Message::Bar(value) => {
                self.bar = value;
                self.trouble.clear();
            }
            Message::Submit => {
                // One match in the list is what they meant.
                let found = self.matches();
                if let [only] = found[..]
                    && !self.bar.trim().is_empty()
                {
                    return self.update(Message::Open(only));
                }
                let state = self.state.clone();
                let what = self.bar.clone();
                let mut items = self.items.clone();
                return background(
                    move || {
                        let mut all: Vec<_> = items.iter().map(|i| i.artifact.clone()).collect();
                        let at = artifact::open(&mut all, &what)?;
                        let item = Item::new(&state, all[at].clone());
                        if at == items.len() {
                            items.push(item)
                        } else {
                            items[at] = item
                        }
                        artifact::save(&state, &all)?;
                        Ok((items, at))
                    },
                    Message::Opened,
                );
            }
            Message::Opened(Ok((items, at))) => {
                self.items = items;
                return self.update(Message::Open(at));
            }
            Message::Opened(Err(e)) => self.trouble = vec![e],
            Message::Open(index) => {
                self.bar.clear();
                self.show(index);
            }
            Message::Close => {
                if !self.bar.is_empty() {
                    self.bar.clear();
                    self.trouble.clear();
                    return Task::none();
                }
                if self.zoom.is_some() {
                    return self.update(Message::Zoom(None));
                }
                self.open = None;
                self.trouble.clear();
                self.revealed = Instant::now() - Duration::from_secs(5);
                return iced::widget::operation::focus(BAR);
            }
            Message::Read => {
                let Some(index) = self.open.filter(|_| self.reading.is_none()) else {
                    return Task::none();
                };
                let (done, total) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(1)));
                let stop = Arc::new(AtomicBool::new(false));
                self.reading = Some(Reading {
                    index,
                    done: done.clone(),
                    total: total.clone(),
                    stop: stop.clone(),
                    began: Instant::now(),
                });
                let state = self.state.clone();
                let artifact = self.items[index].artifact.clone();
                return background(
                    move || {
                        artifact.read(
                            &state,
                            &Watch {
                                stop: &stop,
                                progress: &|d, t| {
                                    done.store(d, Relaxed);
                                    total.store(t, Relaxed);
                                },
                            },
                        )?;
                        Ok(Item::new(&state, artifact))
                    },
                    move |r| Message::ReadDone(index, r),
                );
            }
            Message::StopReading => {
                if let Some(reading) = &self.reading {
                    reading.stop.store(true, Relaxed)
                }
            }
            Message::ReadDone(index, result) => {
                let stopped = self.reading.take().is_some_and(|r| r.stop.load(Relaxed));
                match result {
                    Ok(item) => {
                        self.items[index] = item;
                        self.revealed = Instant::now();
                        self.now = self.revealed;
                    }
                    Err(e) if !stopped => self.trouble = vec![e],
                    Err(_) => {}
                }
            }
            Message::Ask => {
                let Some(at) = self.open.filter(|_| self.asking.is_none()) else {
                    return Task::none();
                };
                let sources = match index::load(&self.state.join("discovery.json")) {
                    Ok(sources) if sources.iter().any(|s| s.enabled) => sources,
                    Ok(_) => {
                        self.trouble = vec!["No sources are switched on yet".into()];
                        return Task::none();
                    }
                    Err(e) => {
                        self.trouble = vec![format!("Your source list: {e:#}")];
                        return Task::none();
                    }
                };
                self.asking = Some(at);
                self.trouble.clear();
                let state = self.state.clone();
                let artifact = self.items[at].artifact.clone();
                return Task::perform(
                    async move {
                        let (found, errors) = artifact::ask(&state, &artifact, sources).await;
                        let item =
                            tokio::task::spawn_blocking(move || Item::new(&state, found)).await;
                        (item, errors)
                    },
                    move |(item, errors)| match item {
                        Ok(item) => Message::Asked(at, item, errors),
                        Err(e) => Message::Opened(Err(e.to_string())),
                    },
                );
            }
            Message::Asked(at, item, errors) => {
                self.asking = None;
                if self.open == Some(at) && self.zoom.is_none() {
                    self.view = (0., item.comparison.total.max(1) as f64);
                    self.from = self.view;
                }
                self.items[at] = item;
                self.trouble = errors;
                self.revealed = Instant::now();
                self.now = self.revealed;
                return self.save();
            }
            Message::Hover(at) => self.hover = at,
            Message::Zoom(file) => {
                let Some(item) = self.open.map(|i| &self.items[i]) else {
                    return Task::none();
                };
                self.from = self.shown();
                self.zoom = if self.zoom == file { None } else { file };
                self.view = match self.zoom.and_then(|f| item.comparison.files.get(f)) {
                    Some(f) => (f.start as f64, (f.start + f.size.max(1)) as f64),
                    None => (0., item.comparison.total.max(1) as f64),
                };
                self.zoomed = Instant::now();
                self.now = self.zoomed;
            }
            Message::Visit(link) => {
                if link.starts_with("https://") {
                    let opener = if cfg!(windows) {
                        "explorer"
                    } else {
                        "xdg-open"
                    };
                    if let Err(e) = std::process::Command::new(opener).arg(link).spawn() {
                        self.trouble = vec![format!("Couldn't open your browser: {e}")]
                    }
                }
            }
            Message::Tick => self.moving = moving(&self.state),
            Message::Frame(now) => self.now = now,
        }
        Task::none()
    }

    /// The stretch of the axis on screen right now, mid-zoom included.
    fn shown(&self) -> (f64, f64) {
        let t = ease(self.since(self.zoomed, 420.)) as f64;
        (
            self.from.0 + (self.view.0 - self.from.0) * t,
            self.from.1 + (self.view.1 - self.from.1) * t,
        )
    }

    fn matches(&self) -> Vec<usize> {
        let q = self.bar.trim().to_lowercase();
        (0..self.items.len())
            .filter(|&i| {
                let a = &self.items[i].artifact;
                q.is_empty()
                    || a.name.to_lowercase().contains(&q)
                    || a.repo
                        .as_ref()
                        .is_some_and(|r| r.to_lowercase().contains(&q))
                    || a.copies
                        .iter()
                        .any(|c| c.torrent.as_ref().is_some_and(|h| h.starts_with(&q)))
            })
            .collect()
    }

    fn view(&self) -> Element<'_, Message> {
        iced::widget::responsive(|size| self.page(size.width < 860.)).into()
    }

    fn page(&self, narrow: bool) -> Element<'_, Message> {
        let bar = text_input("Name, folder, magnet or hash", &self.bar)
            .id(BAR)
            .on_input(Message::Bar)
            .on_submit(Message::Submit)
            .size(17)
            .padding([13, 18])
            .style(|_, status| text_input::Style {
                background: Color::from_rgb(0.075, 0.078, 0.088).into(),
                border: iced::border::rounded(10).width(1).color(
                    if matches!(status, text_input::Status::Focused { .. }) {
                        Color::from_rgb(0.42, 0.43, 0.46)
                    } else {
                        Color::from_rgb(0.15, 0.155, 0.17)
                    },
                ),
                icon: SOFT,
                placeholder: SOFT,
                value: INK,
                selection: Color::from_rgb(0.28, 0.30, 0.36),
            });
        // While typing, the list answers, whatever was open.
        let body = match self.open {
            Some(i) if self.bar.is_empty() && i < self.items.len() => self.compare(i, narrow),
            _ => self.list(narrow),
        };
        let top = row![]
            .extend(
                (self.open.is_some() && self.bar.is_empty())
                    .then(|| plain("Back", Some(Message::Close))),
            )
            .push(bar)
            .spacing(12)
            .align_y(Center);
        let mut page = column![top].spacing(26);
        for line in &self.trouble {
            page = page.push(text(line).size(14).color(CONFLICT));
        }
        container(page.push(body))
            .padding(iced::Padding::from(if narrow { [14, 14] } else { [24, 36] }).bottom(0))
            .width(Fill)
            .height(Fill)
            .into()
    }

    fn list(&self, narrow: bool) -> Element<'_, Message> {
        let mut rows = column![].spacing(8);
        for (i, m) in self.moving.iter().enumerate() {
            let line = format!(
                "{} of {}, {}/s",
                bytes(m.have),
                bytes(m.comparison.total),
                bytes(m.rate)
            );
            rows = rows.push(
                container(self.entry(
                    narrow,
                    1000 + i as u64,
                    &m.name,
                    line,
                    SOFT,
                    &m.comparison,
                    None,
                ))
                .padding(if narrow { [12, 4] } else { [14, 16] }),
            );
        }
        let found = self.matches();
        for &i in &found {
            let item = &self.items[i];
            let c = &item.comparison;
            let bad = c.lanes.iter().any(|l| l.verdict() == Verdict::Differs);
            let entry = self.entry(
                narrow,
                i as u64,
                item.title(),
                format!("{}    {}", c.headline, bytes(c.total)),
                if bad && c.read { CONFLICT } else { SOFT },
                c,
                Some(&item.texture),
            );
            rows = rows.push(
                button(entry)
                    .padding(if narrow { [12, 4] } else { [14, 16] })
                    .width(Fill)
                    .style(|_, status| {
                        quiet(match status {
                            button::Status::Hovered | button::Status::Pressed => 0.055,
                            _ => 0.,
                        })
                    })
                    .on_press(Message::Open(i)),
            );
        }
        if found.is_empty() && self.loaded {
            let hint = if self.items.is_empty() {
                "Nothing here yet. Paste a folder you want checked, or a repo name."
            } else {
                "Not one of yours. Press Enter to look it up by name, folder or magnet."
            };
            rows = rows.push(
                container(text(hint).size(16).color(SOFT)).padding(if narrow {
                    [12, 4]
                } else {
                    [14, 16]
                }),
            );
        }
        scrollable(rows.padding(iced::Padding::default().bottom(24)))
            .direction(rail())
            .height(Fill)
            .into()
    }

    #[allow(clippy::too_many_arguments)]
    fn entry<'a>(
        &'a self,
        narrow: bool,
        id: u64,
        name: &'a str,
        line: String,
        tint: Color,
        comparison: &'a Comparison,
        texture: Option<&'a Texture>,
    ) -> Element<'a, Message> {
        static BLANK: std::sync::LazyLock<Texture> = std::sync::LazyLock::new(Texture::default);
        let strip = iced::widget::shader(Stage {
            id,
            comparison,
            texture: texture.unwrap_or(&BLANK),
            look: Look {
                reveal: self.since(self.revealed, 1500.).clamp(0., 1.),
                split: 0.,
                reading: -1.,
                focus: None,
                view: (0., comparison.total.max(1) as f64),
            },
            strip: true,
            rack: Rack { narrow },
            on_hover: None,
        })
        .width(Fill)
        .height(40);
        let (name, line) = (text(name).color(INK), text(line).size(14).color(tint));
        let words: Element<_> = if narrow {
            column![name.size(16), line.size(13)].spacing(3).into()
        } else {
            row![name.size(19).width(Fill), line]
                .spacing(20)
                .align_y(Center)
                .into()
        };
        column![words, strip].spacing(11).into()
    }

    fn compare(&self, index: usize, narrow: bool) -> Element<'_, Message> {
        let item = &self.items[index];
        let c = &item.comparison;
        let read = self.reading.as_ref().filter(|r| r.index == index);
        let have = item.artifact.folders().next().is_some();

        let mut actions = row![].spacing(8).align_y(Center);
        if let Some(r) = read {
            let (done, total) = (r.done.load(Relaxed), r.total.load(Relaxed));
            let rate = done as f64 / r.began.elapsed().as_secs_f64().max(0.2);
            actions = actions
                .push(
                    text(format!(
                        "{} of {}, {}/s",
                        bytes(done),
                        bytes(total),
                        bytes(rate as u64)
                    ))
                    .size(14)
                    .color(SOFT),
                )
                .push(plain("Stop", Some(Message::StopReading)));
        } else if have && (!c.read || c.unread) {
            actions = actions.push(solid(
                if c.read {
                    "Read my copy again"
                } else {
                    "Read my copy"
                },
                self.reading.is_none().then_some(Message::Read),
            ));
        }
        let asking = self.asking == Some(index);
        actions = actions.push(plain(
            if asking {
                "Asking…"
            } else {
                "Ask my sources"
            },
            self.asking.is_none().then_some(Message::Ask),
        ));

        let title = column![
            text(item.title())
                .size(if narrow { 22 } else { 32 })
                .color(INK),
            text(format!("{}    {}", c.headline, bytes(c.total)))
                .size(16)
                .color(SOFT),
        ]
        .extend(
            item.artifact
                .folders()
                .next()
                .map(|path| text(path.display().to_string()).size(13).color(SOFT).into()),
        )
        .spacing(7)
        .width(Fill);
        let head: Element<_> = if narrow {
            column![title, actions].spacing(14).into()
        } else {
            row![title, actions].align_y(Center).into()
        };

        let shown = self.shown();
        let lanes = c.lanes.len().min(stage::LANES);
        let rack = Rack { narrow };
        let (mut labels, mut notes, mut above) = (column![], column![], column![]);
        for (i, lane) in c.lanes.iter().take(lanes).enumerate() {
            let (_, tall) = rack.place(i);
            let gap = if i == 0 { 0. } else { rack.gap() };
            let copy = &item.artifact.copies[lane.copy];
            let seeds = copy
                .seeds
                .map_or(String::new(), |n| format!("  {n} seeding"));
            let name = text(&copy.source)
                .size(if i == 0 { 16 } else { 14 })
                .color(INK)
                .wrapping(text::Wrapping::None);
            let label = row![name, text(seeds).size(12).color(SOFT)].align_y(Center);
            // Rows are built below, once the note is known.
            let tint = match lane.verdict() {
                Verdict::Differs => CONFLICT,
                Verdict::Proven => INK,
                _ => SOFT,
            };
            let note = text(&lane.note).size(14).color(tint);
            // A conflict leads to the file at fault. Anything else leads to its page.
            let trouble = lane.files.iter().position(|&v| v == Verdict::Differs);
            let link = copy
                .link
                .clone()
                .filter(|l| l.starts_with("https://") && !l.ends_with(".torrent"));
            let press = match (trouble, link) {
                (Some(file), _) => Some(Message::Zoom(Some(file))),
                (None, link) => link.map(Message::Visit),
            };
            let note: Element<_> = match press {
                Some(press) => button(note)
                    .padding(0)
                    .style(|_, _| quiet(0.))
                    .on_press(press)
                    .into(),
                None => note.into(),
            };
            if narrow {
                above = above
                    .push(
                        container(
                            row![label, space().width(Fill), note]
                                .spacing(10)
                                .align_y(Center),
                        )
                        .height(Rack::WORDS)
                        .center_y(Rack::WORDS)
                        .clip(true),
                    )
                    .push(space().height(tall));
            } else {
                labels = labels
                    .push(space().height(gap))
                    .push(container(label).height(tall).center_y(tall).width(LABELS));
                notes = notes
                    .push(space().height(gap))
                    .push(container(note).height(tall).center_y(tall).width(NOTES));
            }
        }
        let drawing = iced::widget::shader(Stage {
            id: 9999,
            comparison: c,
            texture: &item.texture,
            look: Look {
                reveal: self.since(self.revealed, 1500.).clamp(0., 1.),
                split: ease(self.since(self.opened, 620.)),
                reading: read.map_or(-1., |r| {
                    r.done.load(Relaxed) as f32 / r.total.load(Relaxed).max(1) as f32
                }),
                focus: None,
                view: shown,
            },
            strip: false,
            rack,
            on_hover: Some(Message::Hover),
        })
        .width(Fill)
        .height(rack.height(lanes).max(1.));
        let stage: Element<_> = if narrow {
            iced::widget::stack![drawing, above].into()
        } else {
            row![labels, drawing, space().width(22), notes].into()
        };

        column![
            container(head).padding([0, if narrow { 0 } else { 12 }]),
            scrollable(
                column![
                    space().height(26),
                    container(stage).padding(iced::Padding::default().left(if narrow {
                        0
                    } else {
                        12
                    })),
                    self.under(c, shown, narrow),
                    self.files(item, narrow),
                ]
                .padding(iced::Padding::default().bottom(24).right(14))
            )
            .direction(rail())
            .height(Fill)
        ]
        .into()
    }

    /// What the pointer is on, right under the lanes.
    fn under<'a>(
        &self,
        c: &'a Comparison,
        shown: (f64, f64),
        narrow: bool,
    ) -> Element<'a, Message> {
        let words = match self.hover {
            Some(x) => {
                let at = (shown.0 + (shown.1 - shown.0) * x as f64) as u64;
                let i = c.files.partition_point(|f| f.start <= at).max(1) - 1;
                c.files.get(i).map_or(String::new(), |f| {
                    format!("{}    {} in", f.path, exact(at.saturating_sub(f.start)))
                })
            }
            None => match self.zoom.and_then(|z| c.files.get(z)) {
                Some(f) => format!("Showing only {}", f.path),
                None => String::new(),
            },
        };
        row![
            space().width(if narrow { 0. } else { LABELS + 12. }),
            text(words).size(13).color(SOFT)
        ]
        .height(34)
        .align_y(Center)
        .into()
    }

    fn files<'a>(&self, item: &'a Item, narrow: bool) -> Element<'a, Message> {
        let c = &item.comparison;
        let mut order: Vec<usize> = (0..c.files.len()).collect();
        // Trouble first, then size.
        let bad = |i: usize| {
            c.lanes
                .iter()
                .any(|l| l.files.get(i) == Some(&Verdict::Differs))
        };
        order.sort_by_key(|&i| (!bad(i), std::cmp::Reverse(c.files[i].size)));
        let mut list = column![];
        for &i in order.iter().take(200) {
            let file = &c.files[i];
            let who = |v: Verdict| -> Vec<&str> {
                c.lanes
                    .iter()
                    .filter(|l| !l.yours && l.files.get(i) == Some(&v))
                    .map(|l| item.artifact.copies[l.copy].source.as_str())
                    .collect()
            };
            let (differs, same, size) = (
                who(Verdict::Differs),
                who(Verdict::Proven),
                who(Verdict::SizeOnly),
            );
            let words = if !differs.is_empty() {
                format!("Differs from {}", differs.join(", "))
            } else if !same.is_empty() {
                format!("Same in {}", same.join(", "))
            } else if !size.is_empty() {
                format!("Same size in {}", size.join(", "))
            } else {
                "Only here".into()
            };
            let zoomed = self.zoom == Some(i);
            list = list.push(
                button({
                    let tint = if differs.is_empty() { SOFT } else { CONFLICT };
                    let name = text(&file.path).size(14).color(INK).width(Fill);
                    let words = text(words).size(13).color(tint).width(Fill);
                    let size = text(bytes(file.size)).size(13).color(SOFT);
                    let line: Element<_> = if narrow {
                        column![row![name, size].spacing(12), words]
                            .spacing(3)
                            .into()
                    } else {
                        row![name, words, size.width(84).align_x(iced::Right)]
                            .spacing(18)
                            .align_y(Center)
                            .into()
                    };
                    line
                })
                .padding(if narrow { [8, 4] } else { [8, 12] })
                .width(Fill)
                .style(move |_, status| {
                    quiet(match status {
                        _ if zoomed => 0.085,
                        button::Status::Hovered | button::Status::Pressed => 0.055,
                        _ => 0.,
                    })
                })
                .on_press(Message::Zoom(Some(i))),
            );
        }
        if order.len() > 200 {
            let rest = format!("and {} smaller files", order.len() - 200);
            list = list.push(container(text(rest).size(13).color(SOFT)).padding([8, 12]));
        }
        if c.elsewhere.0 > 0 {
            let (n, size) = c.elsewhere;
            let words = format!(
                "{n} more listed by others that you don't have, {}",
                bytes(size)
            );
            list = list.push(container(text(words).size(13).color(SOFT)).padding([8, 12]));
        }
        list.into()
    }
}

fn rail() -> scrollable::Direction {
    scrollable::Direction::Vertical(scrollable::Scrollbar::new().width(5).scroller_width(5))
}

fn quiet(lift: f32) -> button::Style {
    button::Style {
        background: (lift > 0.).then(|| Color::from_rgb(lift, lift + 0.003, lift + 0.012).into()),
        text_color: INK,
        border: iced::border::rounded(10),
        ..Default::default()
    }
}

fn solid(label: &str, press: Option<Message>) -> Element<'_, Message> {
    button(text(label).size(14))
        .padding([9, 16])
        .style(|_, status| button::Style {
            background: Some(
                match status {
                    button::Status::Hovered | button::Status::Pressed => Color::WHITE,
                    button::Status::Disabled => Color::from_rgb(0.4, 0.4, 0.4),
                    _ => INK,
                }
                .into(),
            ),
            text_color: GROUND,
            border: iced::border::rounded(8),
            ..Default::default()
        })
        .on_press_maybe(press)
        .into()
}

fn plain(label: &str, press: Option<Message>) -> Element<'_, Message> {
    button(text(label).size(14))
        .padding([9, 16])
        .style(|_, status| button::Style {
            background: Some(
                match status {
                    button::Status::Hovered | button::Status::Pressed => {
                        Color::from_rgb(0.15, 0.155, 0.17)
                    }
                    _ => Color::from_rgb(0.095, 0.098, 0.11),
                }
                .into(),
            ),
            text_color: if matches!(status, button::Status::Disabled) {
                SOFT
            } else {
                INK
            },
            border: iced::border::rounded(8),
            ..Default::default()
        })
        .on_press_maybe(press)
        .into()
}
