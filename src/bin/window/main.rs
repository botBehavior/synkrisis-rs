//! Synkrisis: find anything, get it fast, keep it, and keep it online.
#![cfg_attr(windows, windows_subsystem = "windows")]
mod found;
mod look;
mod swarm;

use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    process::Command,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use clap::Parser;
use found::Found;
use iced::{
    Center, Element, Fill, Subscription, Task, Theme,
    widget::{
        button, checkbox, column, container, pick_list, row, scrollable, space, text, text_input,
    },
};
use look::*;
use swarm::Swarm;
use synkrisis::{
    artifact::{self, bytes},
    control,
    desk::{Desk, Item, Status, Workers},
    hub,
    index::{self, Hit, Kind, Source},
    runs, sharing,
};

const BAR: &str = "bar";
const ARCS: usize = 128;
/// How long a piece that just landed stays bright.
const FRESH: f32 = 1.1;
const KINDS: [Kind; 7] = [
    Kind::BitFace,
    Kind::OpenFace,
    Kind::HuggingBay,
    Kind::NostrFace,
    Kind::Hub,
    Kind::Torznab,
    Kind::Json,
];

#[derive(Parser)]
#[command(version, about = "Find, get, keep and share")]
struct Arguments {
    #[arg(long, env = "SYNKRISIS_STATE_DIR")]
    state_dir: Option<PathBuf>,
    /// Share only with this computer, for testing.
    #[arg(long, hide = true)]
    loopback: bool,
    /// Look for or open this on start.
    what: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tab {
    Library,
    Discover,
    Settings,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Ask {
    Trending,
    Fading,
    Named(String),
}

/// What the sources have said so far.
#[derive(Default)]
struct Answers {
    ticket: u64,
    trending: bool,
    waiting: Vec<String>,
    said: Vec<(String, Vec<Hit>)>,
    errors: Vec<String>,
    all: Vec<Found>,
    asked: Option<Instant>,
}

enum Page {
    /// Something out there.
    Out(Out),
    /// Something of yours.
    Mine {
        id: String,
        files: Option<Result<Vec<(String, u64)>, String>>,
    },
}

struct Out {
    found: Found,
    ticket: u64,
    /// Its files, for a repository.
    files: Option<Result<Vec<(String, u64)>, String>>,
    skip: HashSet<usize>,
    /// Other sources still being asked about this one release.
    asking: usize,
}

struct App {
    workers: Workers,
    desk: Desk,
    /// The library couldn't be opened, so nothing here may write to it.
    broken: Option<String>,
    _lock: Option<std::fs::File>,
    sources: Vec<Source>,
    tab: Tab,
    ask: Ask,
    answers: Answers,
    page: Option<Page>,
    bar: String,
    trouble: Option<String>,
    /// Trouble with one thing you have.
    wrong: HashMap<String, String>,
    busy: HashSet<String>,
    runs: Vec<runs::Listed>,
    shares: HashMap<String, sharing::Share>,
    /// Arcs of what is arriving, and when each last grew.
    arcs: HashMap<String, Vec<(f32, Option<Instant>)>>,
    sent: Vec<(Instant, u64)>,
    copied: Option<Instant>,
    leaving: Option<String>,
    ticket: u64,
    began: Instant,
    now: Instant,
    polling: bool,
    // Settings being typed.
    folder: String,
    trackers: String,
    draft: (String, Kind, String),
}

#[derive(Debug, Clone)]
enum Way {
    Repo,
    Swarm,
    File,
}

#[derive(Debug, Clone)]
enum Message {
    Bar(String),
    Submit,
    Go(Tab),
    Look(Ask),
    Said(u64, String, Result<Vec<Hit>, String>),
    Open(Found),
    OpenMine(String),
    Listed(u64, Result<Vec<(String, u64)>, String>),
    Walked(String, Result<Vec<(String, u64)>, String>),
    SaidOne(u64, Result<Vec<Hit>, String>),
    Pick(usize, bool),
    PickAll(bool),
    Get(Way),
    Pause(String),
    Resume(String),
    Paused(String, Result<Item, String>),
    Share(String, bool),
    Shared(String, Result<String, String>),
    Unshare(String),
    Unshared(String, Result<(), String>),
    Remove(String),
    Folder(PathBuf),
    Copy(String),
    Back,
    Poll,
    Polled(Vec<runs::Listed>, HashMap<String, sharing::Share>),
    Frame,
    SaveTo(String),
    Trackers(String),
    SaveSettings,
    Toggle(usize, bool),
    Drop(usize),
    Name(String),
    Sort(Kind),
    Address(String),
    Add,
}

fn main() -> Result<()> {
    let arguments = Arguments::parse();
    let state = match arguments.state_dir {
        Some(state) => state,
        None => control::default_state_dir()?,
    };
    let program = std::env::current_exe()?.with_file_name(if cfg!(windows) {
        "synkrisis.exe"
    } else {
        "synkrisis"
    });
    let workers = Workers {
        state,
        program,
        loopback: arguments.loopback,
    };
    let what = arguments.what;
    iced::application(
        move || App::new(workers.clone(), what.clone()),
        App::update,
        App::view,
    )
    .title("Synkrisis")
    .theme(Theme::custom(
        "Synkrisis",
        iced::theme::Palette {
            background: GROUND,
            text: INK,
            primary: INK,
            success: INK,
            warning: GOLD,
            danger: TROUBLE,
        },
    ))
    .default_font(iced::Font::with_name("Adwaita Sans"))
    .window(iced::window::Settings {
        size: iced::Size::new(1240., 840.),
        min_size: Some(iced::Size::new(340., 420.)),
        ..Default::default()
    })
    .subscription(App::subscription)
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

/// How full each arc of the ring is, from the piece maps the worker writes.
fn arcs(run: &runs::Run) -> Vec<f32> {
    let total: u64 = run.jobs.iter().map(|j| j.total.unwrap_or(j.bytes)).sum();
    let mut have = vec![0f64; ARCS];
    let wide = total.max(1) as f64 / ARCS as f64;
    let mut fill = |start: f64, end: f64, share: f64| {
        let mut at = start;
        while at < end {
            let i = ((at / wide) as usize).min(ARCS - 1);
            let stop = if i == ARCS - 1 {
                end
            } else {
                end.min((i + 1) as f64 * wide)
            };
            have[i] += (stop - at) * share;
            // Rounding must never stall the walk.
            at = stop.max(at + 1e-3);
        }
    };
    let mut start = 0u64;
    for job in &run.jobs {
        let size = job.total.unwrap_or(job.bytes);
        match job.piece_map.as_ref().filter(|m| m.valid()) {
            Some(map) if job.state != runs::State::Done => {
                for (i, &held) in map.local.iter().enumerate() {
                    let bounds = map.bounds(i);
                    let at = |p: u32| (start + (p as u64 * map.piece_bytes).min(size)) as f64;
                    let pieces = (bounds.end - bounds.start).max(1);
                    fill(
                        at(bounds.start),
                        at(bounds.end),
                        held as f64 / pieces as f64,
                    );
                }
            }
            // Without a map only the amount is known, so draw it as an amount.
            _ => fill(start as f64, (start + job.bytes.min(size)) as f64, 1.),
        }
        start += size;
    }
    have.iter().map(|h| (h / wide).min(1.) as f32).collect()
}

fn people(n: u64) -> String {
    match n {
        0 => "Nobody seeding".into(),
        n => format!("{n} seeding"),
    }
}

fn count(n: u64) -> String {
    match n {
        0..10_000 => n.to_string(),
        10_000..1_000_000 => format!("{}K", n / 1000),
        _ => format!("{:.1}M", n as f64 / 1e6),
    }
}

fn left(seconds: u64) -> String {
    match seconds {
        0..60 => format!("{seconds} s left"),
        60..3600 => format!("{} min left", seconds.div_ceil(60)),
        _ => format!("{} h {} min left", seconds / 3600, seconds % 3600 / 60),
    }
}

fn origin(address: &str) -> String {
    let host = reqwest::Url::parse(address)
        .ok()
        .and_then(|u| u.host_str().map(str::to_owned))
        .unwrap_or_else(|| address.to_owned());
    if host == "huggingface.co" || host.ends_with(".hf.co") || host.ends_with(".huggingface.co") {
        "Hugging Face".into()
    } else {
        host
    }
}

impl App {
    fn new(workers: Workers, what: Option<String>) -> (Self, Task<Message>) {
        let mut broken = None;
        let lock = claim(&workers.state)
            .map_err(|e| broken = Some(format!("{e:#}")))
            .ok();
        let desk = Desk::load(&workers.state).unwrap_or_else(|e| {
            broken = Some(format!("Your library couldn't be read: {e:#}"));
            Desk::default()
        });
        let mut trouble = None;
        let sources = index::load(&workers.state.join("discovery.json")).unwrap_or_else(|e| {
            trouble = Some(format!("Your sources couldn't be read: {e:#}"));
            vec![]
        });
        let now = Instant::now();
        let mut app = Self {
            folder: desk.folder.display().to_string(),
            trackers: desk.trackers.join(" "),
            tab: Tab::Library,
            workers,
            desk,
            broken,
            _lock: lock,
            sources,
            ask: Ask::Trending,
            answers: Answers::default(),
            page: None,
            bar: String::new(),
            trouble,
            wrong: HashMap::new(),
            busy: HashSet::new(),
            runs: vec![],
            shares: HashMap::new(),
            arcs: HashMap::new(),
            sent: vec![],
            copied: None,
            leaving: None,
            ticket: 0,
            began: now,
            now,
            polling: false,
            draft: (String::new(), Kind::BitFace, String::new()),
        };
        let mut tasks = vec![iced::widget::operation::focus(BAR), app.poll()];
        if app.broken.is_none() {
            // What you chose to keep online comes back online.
            let online = Desk::online(&app.workers.state, &app.desk.items);
            let back: Vec<String> = app
                .desk
                .items
                .iter()
                .filter(|i| i.share && i.status == Status::Here && !online.contains_key(&i.id))
                .map(|i| i.id.clone())
                .collect();
            app.shares = online;
            for id in back {
                tasks.push(app.share(id, false));
            }
            if let Some(what) = what {
                app.bar = what;
                tasks.push(app.update(Message::Submit));
            }
        }
        (app, Task::batch(tasks))
    }

    fn subscription(&self) -> Subscription<Message> {
        let mut all = vec![
            // Every look costs a redraw, so look often only while something is moving.
            iced::time::every(Duration::from_millis(if self.moving() {
                500
            } else {
                3000
            }))
            .map(|_| Message::Poll),
            // Heard even while the bar has focus, which would otherwise swallow it.
            iced::event::listen_with(|event, _, _| match event {
                iced::Event::Keyboard(iced::keyboard::Event::KeyPressed {
                    key: iced::keyboard::Key::Named(iced::keyboard::key::Named::Escape),
                    ..
                }) => Some(Message::Back),
                _ => None,
            }),
        ];
        if self.arriving() {
            all.push(iced::time::every(Duration::from_millis(33)).map(|_| Message::Frame))
        }
        Subscription::batch(all)
    }

    fn arriving(&self) -> bool {
        self.desk.items.iter().any(|i| i.status == Status::Getting)
    }

    fn moving(&self) -> bool {
        self.arriving() || !self.busy.is_empty() || !self.shares.is_empty()
    }

    fn poll(&mut self) -> Task<Message> {
        if self.polling || self.broken.is_some() {
            return Task::none();
        }
        self.polling = true;
        let state = self.workers.state.clone();
        let items = self.desk.items.clone();
        Task::perform(
            async move {
                tokio::task::spawn_blocking(move || {
                    (
                        runs::list(&state).unwrap_or_default(),
                        Desk::online(&state, &items),
                    )
                })
                .await
                .unwrap_or_default()
            },
            |(runs, shares)| Message::Polled(runs, shares),
        )
    }

    fn save(&mut self) {
        if self.broken.is_some() {
            return;
        }
        if let Err(e) = self.desk.save(&self.workers.state) {
            self.trouble = Some(format!("Your library couldn't be saved: {e:#}"))
        }
    }

    fn item(&self, id: &str) -> Option<&Item> {
        self.desk.items.iter().find(|i| i.id == id)
    }

    fn item_mut(&mut self, id: &str) -> Option<&mut Item> {
        self.desk.items.iter_mut().find(|i| i.id == id)
    }

    /// The one of yours that is this release, if you have it.
    fn mine(&self, found: &Found) -> Option<&Item> {
        self.desk.items.iter().find(|i| {
            let name = i.name.eq_ignore_ascii_case(&found.name);
            let same = [&found.repo, &found.file]
                .iter()
                .any(|w| w.as_deref() == Some(i.what.as_str()));
            i.only.is_empty() && (name || same)
        })
    }

    fn enabled(&self) -> Vec<Source> {
        self.sources.iter().filter(|s| s.enabled).cloned().collect()
    }

    /// Ask every source at once, and show each answer as it lands.
    fn look(&mut self, ask: Ask) -> Task<Message> {
        self.page = None;
        self.tab = Tab::Discover;
        let trending = !matches!(ask, Ask::Named(_));
        // Both of these read the same lists, so switching between them asks nobody again.
        let same = trending
            && self.answers.trending
            && self
                .answers
                .asked
                .is_some_and(|t| t.elapsed() < Duration::from_secs(600))
            && self.answers.errors.is_empty();
        let term = match &ask {
            Ask::Named(term) => term.clone(),
            _ => String::new(),
        };
        self.ask = ask;
        if same {
            return Task::none();
        }
        self.ticket += 1;
        let ticket = self.ticket;
        let sources = self.enabled();
        self.answers = Answers {
            ticket,
            trending,
            waiting: sources.iter().map(|s| s.name.clone()).collect(),
            asked: Some(Instant::now()),
            ..Default::default()
        };
        Task::batch(sources.into_iter().map(|source| {
            let term = term.clone();
            let name = source.name.clone();
            Task::perform(
                async move { index::lookup(&source, &term, trending).await },
                move |r| Message::Said(ticket, name.clone(), r.map_err(|e| format!("{e:#}"))),
            )
        }))
    }

    fn open(&mut self, found: Found) -> Task<Message> {
        self.ticket += 1;
        let ticket = self.ticket;
        let mut tasks = vec![];
        if let Some(repo) = found.repo.clone() {
            tasks.push(Task::perform(
                async move { listing(&repo).await },
                move |r| Message::Listed(ticket, r.map_err(|e| format!("{e:#}"))),
            ));
        }
        // A trending list is one page per source. Ask the rest about this release by name.
        let short = found.name.rsplit('/').next().unwrap_or_default().to_owned();
        let heard: Vec<&str> = found.platforms.iter().map(|p| p.source.as_str()).collect();
        let ask: Vec<Source> = self
            .enabled()
            .into_iter()
            .filter(|s| s.kind != Kind::Hub && !heard.contains(&s.name.as_str()))
            .filter(|_| found.repo.is_some())
            .collect();
        let asking = ask.len();
        for source in ask {
            let short = short.clone();
            tasks.push(Task::perform(
                async move { index::lookup(&source, &short, false).await },
                move |r| Message::SaidOne(ticket, r.map_err(|e| format!("{e:#}"))),
            ));
        }
        self.page = Some(Page::Out(Out {
            found,
            ticket,
            files: None,
            skip: HashSet::new(),
            asking,
        }));
        Task::batch(tasks)
    }

    fn open_mine(&mut self, id: String) -> Task<Message> {
        self.leaving = None;
        let Some(item) = self.item(&id) else {
            return Task::none();
        };
        let root = item.root();
        let task = {
            let id = id.clone();
            background(
                move || {
                    let mut files: Vec<_> = artifact::walk(&root)?
                        .into_iter()
                        .map(|f| (f.path, f.size))
                        .collect();
                    files.sort_by_key(|f| std::cmp::Reverse(f.1));
                    Ok(files)
                },
                move |r| Message::Walked(id.clone(), r),
            )
        };
        self.page = Some(Page::Mine { id, files: None });
        task
    }

    fn get(&mut self, way: Way) -> Task<Message> {
        let Some(Page::Out(out)) = &self.page else {
            return Task::none();
        };
        let found = &out.found;
        let swarm = found.swarm();
        let mut item = Item {
            name: found.name.clone(),
            seeders: found.seeders(),
            swarm: swarm.as_ref().map(|(link, _)| link.clone()),
            bytes: found.size().unwrap_or(0),
            ..Default::default()
        };
        let what = match way {
            Way::Repo => found.repo.clone(),
            Way::File => found.file.clone(),
            Way::Swarm => swarm.map(|(link, _)| link),
        };
        item.what = what.unwrap_or_default();
        if let (Way::Repo, Some(Ok(files))) = (&way, &out.files) {
            let kept = files
                .iter()
                .enumerate()
                .filter(|(i, _)| !out.skip.contains(i));
            item.bytes = kept.clone().map(|(_, f)| f.1).sum();
            if !out.skip.is_empty() {
                item.only = kept.map(|(_, f)| f.0.clone()).collect();
                // Part of a release can't stand in for the whole of it.
                item.swarm = None;
            }
        }
        if let Err(e) = self.desk.get(&self.workers, item) {
            self.trouble = Some(format!("{e:#}"));
            return Task::none();
        }
        self.save();
        self.page = None;
        self.tab = Tab::Library;
        self.poll()
    }

    fn share(&mut self, id: String, fresh: bool) -> Task<Message> {
        let trackers = self.desk.trackers.clone();
        self.wrong.remove(&id);
        let Some(item) = self.item_mut(&id) else {
            return Task::none();
        };
        item.share = true;
        let item = item.clone();
        self.busy.insert(id.clone());
        self.save();
        let workers = self.workers.clone();
        Task::perform(
            async move { workers.share(&item, trackers, fresh).await },
            move |r| Message::Shared(id.clone(), r.map_err(|e| format!("{e:#}"))),
        )
    }

    fn update(&mut self, message: Message) -> Task<Message> {
        if self.broken.is_some() {
            return Task::none();
        }
        match message {
            Message::Bar(value) => {
                self.bar = value;
                self.trouble = None;
            }
            Message::Submit => {
                self.trouble = None;
                let what = self.bar.trim().to_owned();
                if what.is_empty() {
                    return Task::none();
                }
                let folder = PathBuf::from(&what);
                if folder.is_absolute() && folder.is_dir() {
                    match self.desk.adopt(&folder) {
                        Ok(()) => {
                            self.save();
                            self.bar.clear();
                            self.page = None;
                            self.tab = Tab::Library;
                        }
                        Err(e) => self.trouble = Some(format!("{e:#}")),
                    }
                    return Task::none();
                }
                return match Found::pasted(&what) {
                    Some(Ok(found)) => {
                        self.bar.clear();
                        self.open(found)
                    }
                    Some(Err(e)) => {
                        self.trouble = Some(e);
                        Task::none()
                    }
                    None => self.look(Ask::Named(what)),
                };
            }
            Message::Go(tab) => {
                self.trouble = None;
                self.page = None;
                self.tab = tab;
                if tab == Tab::Discover
                    && self.answers.asked.is_none()
                    && !self.enabled().is_empty()
                {
                    return self.look(Ask::Trending);
                }
            }
            Message::Look(ask) => return self.look(ask),
            Message::Said(ticket, name, result) => {
                if ticket != self.answers.ticket {
                    return Task::none();
                }
                self.answers.waiting.retain(|n| *n != name);
                match result {
                    Ok(mut hits) => {
                        if self.answers.trending {
                            hits.sort_by_key(|h| std::cmp::Reverse((h.trend, h.seeds, h.downloads)))
                        }
                        self.answers.said.push((name, hits));
                        self.answers.all = found::gather(&self.answers.said);
                        if let Ask::Named(term) = &self.ask {
                            self.answers.all.sort_by_key(|f| !f.is(term))
                        }
                    }
                    Err(e) => self
                        .answers
                        .errors
                        .push(format!("{name} didn't answer: {e}")),
                }
            }
            Message::Open(found) => {
                self.trouble = None;
                return self.open(found);
            }
            Message::OpenMine(id) => {
                self.trouble = None;
                return self.open_mine(id);
            }
            Message::Listed(ticket, result) => {
                if let Some(Page::Out(out)) = &mut self.page
                    && out.ticket == ticket
                {
                    out.files = Some(result)
                }
            }
            Message::Walked(at, result) => {
                if let Some(Page::Mine { id, files }) = &mut self.page
                    && *id == at
                {
                    *files = Some(result)
                }
            }
            Message::SaidOne(ticket, result) => {
                if let Some(Page::Out(out)) = &mut self.page
                    && out.ticket == ticket
                {
                    out.asking = out.asking.saturating_sub(1);
                    let name = out.found.name.clone();
                    let more = index::aggregate(&result.unwrap_or_default())
                        .into_iter()
                        .filter(|g| g.name.eq_ignore_ascii_case(&name))
                        .flat_map(|g| g.platforms);
                    let mut all = out.found.platforms.clone();
                    all.extend(more);
                    let (repo, file) = (out.found.repo.clone(), out.found.file.clone());
                    out.found = Found::new(name, all);
                    // What the page already offers doesn't change under the pointer.
                    out.found.repo = repo;
                    out.found.file = file;
                }
            }
            Message::Pick(i, on) => {
                if let Some(Page::Out(out)) = &mut self.page {
                    if on {
                        out.skip.remove(&i);
                    } else {
                        out.skip.insert(i);
                    }
                }
            }
            Message::PickAll(on) => {
                if let Some(Page::Out(out)) = &mut self.page
                    && let Some(Ok(files)) = &out.files
                {
                    out.skip = if on {
                        HashSet::new()
                    } else {
                        (0..files.len()).collect()
                    }
                }
            }
            Message::Get(way) => return self.get(way),
            Message::Pause(id) => {
                let Some(mut item) = self.item(&id).cloned() else {
                    return Task::none();
                };
                self.busy.insert(id.clone());
                let workers = self.workers.clone();
                return background(
                    move || {
                        workers.pause(&mut item)?;
                        Ok(item)
                    },
                    move |r| Message::Paused(id.clone(), r),
                );
            }
            Message::Paused(id, result) => {
                self.busy.remove(&id);
                match result {
                    Ok(paused) => {
                        if let Some(item) = self.item_mut(&id) {
                            // Bytes kept arriving while it wound down.
                            item.status = paused.status;
                            item.have = item.have.max(paused.have);
                        }
                        self.save();
                    }
                    Err(e) => {
                        self.wrong.insert(id, e);
                    }
                }
            }
            Message::Resume(id) => {
                self.wrong.remove(&id);
                let workers = self.workers.clone();
                let result = self.item_mut(&id).map(|item| workers.resume(item));
                if let Some(Err(e)) = result {
                    self.wrong.insert(id, format!("{e:#}"));
                }
                self.save();
                return self.poll();
            }
            Message::Share(id, fresh) => return self.share(id, fresh),
            Message::Shared(id, result) => {
                self.busy.remove(&id);
                match result {
                    Ok(what) => {
                        if let Some(item) = self.item_mut(&id) {
                            item.swarm = Some(what)
                        }
                    }
                    Err(e) => {
                        let asked = self
                            .item_mut(&id)
                            .is_some_and(|item| std::mem::take(&mut item.share));
                        // Stopping it while it was still checking isn't a failure.
                        if asked {
                            self.wrong.insert(id, e);
                        }
                    }
                }
                self.save();
                return self.poll();
            }
            Message::Unshare(id) => {
                let Some(item) = self.item_mut(&id) else {
                    return Task::none();
                };
                item.share = false;
                let item = item.clone();
                self.save();
                self.busy.insert(id.clone());
                let workers = self.workers.clone();
                return background(
                    move || {
                        workers.unshare(&item)?;
                        for _ in 0..100 {
                            if item.shared(&sharing::list(&workers.state)?).is_none() {
                                return Ok(());
                            }
                            std::thread::sleep(Duration::from_millis(100));
                        }
                        anyhow::bail!("It hasn't gone offline yet")
                    },
                    move |r| Message::Unshared(id.clone(), r),
                );
            }
            Message::Unshared(id, result) => {
                self.busy.remove(&id);
                if let Err(e) = result {
                    self.wrong.insert(id, e);
                }
                return self.poll();
            }
            Message::Remove(id) => {
                if self.leaving.as_ref() != Some(&id) {
                    self.leaving = Some(id);
                    return Task::none();
                }
                self.leaving = None;
                self.desk.remove(&id);
                self.save();
                self.page = None;
            }
            Message::Folder(path) => {
                let opener = if cfg!(windows) {
                    "explorer"
                } else if cfg!(target_os = "macos") {
                    "open"
                } else {
                    "xdg-open"
                };
                match Command::new(opener).arg(path).spawn() {
                    Ok(mut child) => {
                        std::thread::spawn(move || child.wait());
                    }
                    Err(e) => self.trouble = Some(format!("Couldn't open the folder: {e}")),
                }
            }
            Message::Copy(link) => {
                self.copied = Some(Instant::now());
                return iced::clipboard::write(link);
            }
            Message::Back => {
                self.trouble = None;
                self.leaving = None;
                if self.page.take().is_none() {
                    self.bar.clear();
                }
                return iced::widget::operation::focus(BAR);
            }
            Message::Poll => return self.poll(),
            Message::Polled(runs, shares) => {
                self.polling = false;
                self.now = Instant::now();
                self.runs = runs;
                self.shares = shares;
                self.grow();
                if self
                    .desk
                    .settle(&self.workers, &self.runs, &self.shares, &self.busy)
                {
                    self.save();
                    if let Some(Page::Mine { id, .. }) = &self.page {
                        return self.open_mine(id.clone());
                    }
                }
                let sent: u64 = self.desk.items.iter().map(|i| i.sent).sum();
                self.sent.push((self.now, sent));
                let now = self.now;
                self.sent
                    .retain(|(t, _)| now.duration_since(*t) < Duration::from_secs(6));
            }
            Message::Frame => self.now = Instant::now(),
            Message::SaveTo(value) => self.folder = value,
            Message::Trackers(value) => self.trackers = value,
            Message::SaveSettings => {
                let folder = PathBuf::from(self.folder.trim());
                let trackers: Vec<String> = self
                    .trackers
                    .split([' ', ',', '\n'])
                    .filter(|t| !t.is_empty())
                    .map(str::to_owned)
                    .collect();
                let odd = trackers.iter().find(|t| {
                    !reqwest::Url::parse(t)
                        .is_ok_and(|u| matches!(u.scheme(), "http" | "https" | "udp"))
                });
                self.trouble = if !folder.is_absolute() {
                    Some("The folder needs a full path".into())
                } else {
                    odd.map(|t| format!("{t} isn't a tracker address"))
                };
                if self.trouble.is_none() {
                    self.desk.folder = folder;
                    self.desk.trackers = trackers;
                    self.save();
                }
            }
            Message::Toggle(i, on) => {
                let mut next = self.sources.clone();
                next[i].enabled = on;
                self.keep(next);
            }
            Message::Drop(i) => {
                let mut next = self.sources.clone();
                next.remove(i);
                self.keep(next);
            }
            Message::Name(v) => self.draft.0 = v,
            Message::Sort(v) => self.draft.1 = v,
            Message::Address(v) => self.draft.2 = v,
            Message::Add => {
                let mut next = self.sources.clone();
                let address = self.draft.2.trim().to_owned();
                let name = match self.draft.0.trim() {
                    "" => self.draft.1.to_string(),
                    name => name.to_owned(),
                };
                next.push(Source {
                    name,
                    kind: self.draft.1,
                    endpoint: address,
                    enabled: true,
                });
                if self.keep(next) {
                    self.draft = (String::new(), self.draft.1, String::new())
                }
            }
        }
        Task::none()
    }

    /// Save a changed list of sources, or say why it can't be used.
    fn keep(&mut self, next: Vec<Source>) -> bool {
        let path = self.workers.state.join("discovery.json");
        let saved = index::validate(&next).and_then(|()| index::save(&path, &next));
        match saved {
            Ok(()) => {
                self.sources = next;
                self.answers = Answers::default();
                self.trouble = None;
                true
            }
            Err(e) => {
                self.trouble = Some(format!("{e:#}"));
                false
            }
        }
    }

    /// Fold new piece maps in, remembering which arcs just grew.
    fn grow(&mut self) {
        let now = self.now;
        for item in &self.desk.items {
            let Some(run) = item.run(&self.runs) else {
                continue;
            };
            let next = arcs(&run.run);
            match self.arcs.get_mut(&item.id) {
                Some(old) => {
                    for (slot, full) in old.iter_mut().zip(next) {
                        // A resumed worker looks at its files one by one, so its first maps
                        // know less than the last one did.
                        if full > slot.0 + 0.001 {
                            *slot = (full, Some(now))
                        }
                    }
                }
                None => {
                    self.arcs.insert(
                        item.id.clone(),
                        next.into_iter().map(|f| (f, None)).collect(),
                    );
                }
            }
        }
    }

    fn down(&self) -> u64 {
        self.desk
            .items
            .iter()
            .filter(|i| i.status == Status::Getting)
            .filter_map(|i| i.run(&self.runs))
            .map(|r| r.run.bytes_per_second())
            .sum()
    }

    fn up(&self) -> u64 {
        match (self.sent.first(), self.sent.last()) {
            (Some((a, before)), Some((b, after))) if b > a => {
                (after.saturating_sub(*before) as f64 / b.duration_since(*a).as_secs_f64()) as u64
            }
            _ => 0,
        }
    }

    // ------------------------------------------------------------ drawing

    fn view(&self) -> Element<'_, Message> {
        iced::widget::responsive(|size| self.window(size.width < 760.)).into()
    }

    fn window(&self, narrow: bool) -> Element<'_, Message> {
        let edge = if narrow { 14 } else { 36 };
        if let Some(broken) = &self.broken {
            return container(text(broken).size(16)).padding(edge).into();
        }
        let bar = text_input("Search, or paste a link, magnet or folder", &self.bar)
            .id(BAR)
            .on_input(Message::Bar)
            .on_submit(Message::Submit)
            .size(17)
            .padding([13, 18])
            .style(|_, status| field(status));
        let here = |tab| self.tab == tab && self.page.is_none();
        let tabs = row![
            tab("Library", here(Tab::Library), Message::Go(Tab::Library)),
            tab("Discover", here(Tab::Discover), Message::Go(Tab::Discover)),
            tab("Settings", here(Tab::Settings), Message::Go(Tab::Settings)),
        ]
        .spacing(22);
        let top: Element<_> = if narrow {
            column![bar, tabs].spacing(12).into()
        } else {
            row![bar, tabs].spacing(30).align_y(Center).into()
        };
        let mut page = column![top].spacing(if narrow { 14 } else { 24 });
        if let Some(line) = &self.trouble {
            page = page.push(text(line).size(14).color(TROUBLE));
        }
        let body = match (&self.page, self.tab) {
            (Some(Page::Out(out)), _) => self.out(out, narrow),
            (Some(Page::Mine { id, files }), _) => match self.item(id) {
                Some(item) => self.one(item, files.as_ref(), narrow),
                None => space().into(),
            },
            (None, Tab::Library) => self.library(narrow),
            (None, Tab::Discover) => self.discover(narrow),
            (None, Tab::Settings) => self.settings(narrow),
        };
        column![
            container(page.push(body))
                .padding(iced::Padding::from(if narrow { [14, 14] } else { [24, 36] }).bottom(0))
                .width(Fill)
                .height(Fill),
            self.foot(narrow),
        ]
        .into()
    }

    fn foot(&self, narrow: bool) -> Element<'_, Message> {
        let online = self.shares.values().filter(|s| s.ready).count();
        let mut line = row![
            text(format!("↓ {}/s", bytes(self.down()))).size(13),
            text(format!("↑ {}/s", bytes(self.up())))
                .size(13)
                .color(if online > 0 { GOLD } else { SOFT }),
        ]
        .spacing(16);
        if !narrow && (self.arriving() || online > 0) {
            line = line.push(space().width(Fill)).push(
                text("Keeps going when you close this window")
                    .size(13)
                    .color(SOFT),
            );
        }
        container(line)
            .padding([10, if narrow { 18 } else { 40 }])
            .width(Fill)
            .into()
    }

    fn emblem<'a>(&self, swarm: Swarm, side: f32) -> Element<'a, Message> {
        iced::widget::shader(swarm).width(side).height(side).into()
    }

    /// Yours, drawn from what is on disk and who else has it.
    fn drawn(&self, item: &Item, large: bool) -> Swarm {
        let share = self.shares.get(&item.id).filter(|s| s.ready);
        let run = item.run(&self.runs);
        let getting = item.status == Status::Getting;
        // While it arrives, the lights are the people actually sending it.
        let connected = run.filter(|_| getting).and_then(|r| {
            r.run
                .jobs
                .iter()
                .find_map(|j| match &j.piece_map.as_ref()?.supply {
                    synkrisis::pieces::Supply::Swarm { connected, .. } => Some(*connected as u64),
                    _ => None,
                })
        });
        let cells = match (&item.status, self.arcs.get(&item.id)) {
            (Status::Here, _) => Swarm::whole(),
            (_, Some(arcs)) => arcs
                .iter()
                .map(|&(full, grew)| {
                    let age =
                        grew.map_or(9., |t| self.now.saturating_duration_since(t).as_secs_f32());
                    (full, (1. - age / FRESH).max(0.))
                })
                .collect(),
            (_, None) => {
                // Paused before this window opened. The amount is known, the places aren't.
                let full = item.have as f32 / item.bytes.max(1) as f32 * ARCS as f32;
                (0..ARCS)
                    .map(|i| ((full - i as f32).clamp(0., 1.), 0.))
                    .collect()
            }
        };
        Swarm {
            id: swarm::seed(&item.id) ^ large as u64,
            seed: swarm::seed(&item.name),
            lights: connected.or(item.seeders).unwrap_or(0),
            yours: share.is_some(),
            cells,
            time: if getting {
                self.now.saturating_duration_since(self.began).as_secs_f32()
            } else {
                0.
            },
        }
    }

    /// What is happening with something of yours, in words.
    fn state(&self, item: &Item) -> (String, iced::Color) {
        if let Some(wrong) = self.wrong.get(&item.id) {
            return (wrong.clone(), TROUBLE);
        }
        let of = |have: u64| match item.bytes {
            0 => bytes(have),
            all => format!("{} of {}", bytes(have.min(all)), bytes(all)),
        };
        match &item.status {
            Status::Failed(why) => (why.clone(), TROUBLE),
            Status::Paused => (format!("Paused, {}", of(item.have)), SOFT),
            Status::Getting if self.busy.contains(&item.id) => ("Pausing".into(), SOFT),
            Status::Getting => {
                let Some(run) = item.run(&self.runs) else {
                    return ("Starting".into(), SOFT);
                };
                let rate = run.run.bytes_per_second();
                if item.bytes > 0 && item.have >= item.bytes {
                    return ("Checking what arrived".into(), INK);
                }
                if item.have == 0 && rate == 0 {
                    let waited = run.run.updated.saturating_sub(run.run.started);
                    let line = if waited > 30 && item.what.starts_with("magnet:") {
                        "Still looking for someone who has it"
                    } else {
                        "Finding it"
                    };
                    return (line.into(), SOFT);
                }
                let mut line = format!("{}, {}/s", of(item.have), bytes(rate));
                if rate > 0 && item.bytes > item.have {
                    line += &format!(", {}", left((item.bytes - item.have).div_ceil(rate)));
                }
                (line, INK)
            }
            Status::Here => match self.shares.get(&item.id) {
                Some(share) if share.ready => (
                    match item.sent {
                        0 => format!("{}, you're seeding", bytes(item.bytes)),
                        n => format!("{}, you're seeding, {} sent", bytes(item.bytes), bytes(n)),
                    },
                    GOLD,
                ),
                Some(_) => ("Checking every piece before sharing".into(), SOFT),
                None if self.busy.contains(&item.id) => ("Getting ready to share".into(), SOFT),
                None => (
                    match item.seeders {
                        Some(n) => format!("{}, {}", bytes(item.bytes), people(n).to_lowercase()),
                        None => bytes(item.bytes),
                    },
                    SOFT,
                ),
            },
        }
    }

    fn action<'a>(&self, item: &Item) -> Element<'a, Message> {
        let id = item.id.clone();
        let busy = self.busy.contains(&id);
        let free = |m: Message| (!busy).then_some(m);
        match &item.status {
            Status::Getting => plain("Pause", free(Message::Pause(id))),
            Status::Paused => solid("Resume", free(Message::Resume(id))),
            Status::Failed(_) => plain("Try again", free(Message::Resume(id))),
            Status::Here if self.shares.contains_key(&id) => {
                golden("Stop sharing", Some(Message::Unshare(id)))
            }
            Status::Here => plain("Share", free(Message::Share(id, false))),
        }
    }

    fn entry<'a>(
        &self,
        emblem: Swarm,
        name: String,
        line: (String, iced::Color),
        figures: Option<Element<'a, Message>>,
        aside: Option<Element<'a, Message>>,
        open: Message,
        narrow: bool,
    ) -> Element<'a, Message> {
        let side = if narrow { 50. } else { 60. };
        let words = column![
            text(name)
                .size(16)
                .color(INK)
                .font(STRONG)
                .wrapping(text::Wrapping::WordOrGlyph),
            text(line.0)
                .size(13)
                .color(line.1)
                .wrapping(text::Wrapping::WordOrGlyph),
        ]
        .spacing(4)
        .width(Fill);
        let gap = if narrow { 12 } else { 18 };
        let main = row![self.emblem(emblem, side), words]
            .extend(figures)
            .spacing(gap)
            .align_y(Center);
        let press = button(main)
            .padding(if narrow { [8, 4] } else { [9, 12] })
            .width(Fill)
            .style(|_, status| {
                quiet(match status {
                    button::Status::Hovered | button::Status::Pressed => 0.052,
                    _ => 0.,
                })
            })
            .on_press(open);
        row![press].extend(aside).spacing(8).align_y(Center).into()
    }

    fn library(&self, narrow: bool) -> Element<'_, Message> {
        if self.desk.items.is_empty() {
            return column![
                text("Nothing here yet").size(24).font(STRONG),
                text("Search for something, or paste a link, a magnet, or the path of a folder you already have.")
                    .size(15)
                    .color(SOFT),
                row![
                    solid("See what's trending", Some(Message::Look(Ask::Trending))),
                    plain("What needs seeders", Some(Message::Look(Ask::Fading))),
                ]
                .spacing(8),
            ]
            .spacing(14)
            .into();
        }
        let online = self.shares.values().filter(|s| s.ready).count();
        let sent: u64 = self.desk.items.iter().map(|i| i.sent).sum();
        let head = match online {
            0 => format!("{} in your library", self.desk.items.len()),
            1 => "You're keeping 1 thing online".into(),
            n => format!("You're keeping {n} things online"),
        };
        let mut heading = column![text(head).size(24).font(STRONG)].spacing(6);
        if sent > 0 {
            heading = heading.push(
                text(format!("{} sent to other people", bytes(sent)))
                    .size(14)
                    .color(GOLD),
            );
        }
        let order = |i: &&Item| match i.status {
            Status::Getting => 0,
            Status::Failed(_) | Status::Paused => 1,
            Status::Here => 2,
        };
        let mut items: Vec<&Item> = self.desk.items.iter().collect();
        items.sort_by_key(order);
        let rows = items.into_iter().map(|item| {
            self.entry(
                self.drawn(item, false),
                item.name.clone(),
                self.state(item),
                None,
                Some(self.action(item)),
                Message::OpenMine(item.id.clone()),
                narrow,
            )
        });
        column![heading, self.list(column(rows).spacing(4))]
            .spacing(16)
            .into()
    }

    fn list<'a>(&self, rows: iced::widget::Column<'a, Message>) -> Element<'a, Message> {
        scrollable(rows.padding(iced::Padding::default().right(12).bottom(16)))
            .direction(rail())
            .height(Fill)
            .into()
    }

    fn discover(&self, narrow: bool) -> Element<'_, Message> {
        if self.enabled().is_empty() {
            return column![
                text("No sources yet").size(24).font(STRONG),
                text("Synkrisis searches the indexes you choose. Add one to see what's trending and what needs seeders.")
                    .size(15)
                    .color(SOFT),
                solid("Add a source", Some(Message::Go(Tab::Settings))),
            ]
            .spacing(14)
            .into();
        }
        let mut tabs = row![
            tab(
                "Trending",
                self.ask == Ask::Trending,
                Message::Look(Ask::Trending)
            ),
            tab(
                "Needs seeders",
                self.ask == Ask::Fading,
                Message::Look(Ask::Fading)
            ),
        ]
        .spacing(22);
        if let Ask::Named(term) = &self.ask {
            tabs = tabs.push(tab(
                format!("“{term}”"),
                true,
                Message::Look(self.ask.clone()),
            ));
        }
        let mut page = column![tabs].spacing(12);
        if !self.answers.waiting.is_empty() {
            let line = format!("Asking {}", self.answers.waiting.join(", "));
            page = page.push(text(line).size(13).color(SOFT));
        }
        for error in &self.answers.errors {
            page = page.push(text(error).size(13).color(TROUBLE));
        }
        let fading;
        let shown: &[Found] = if self.ask == Ask::Fading {
            fading = found::fading(&self.answers.all);
            &fading
        } else {
            &self.answers.all
        };
        if shown.is_empty() && self.answers.waiting.is_empty() {
            let line = match self.ask {
                Ask::Named(_) => "Nothing by that name in your sources",
                _ => "Your sources had nothing to list",
            };
            return page.push(text(line).size(16)).into();
        }
        let rows = shown.iter().take(120).map(|found| {
            let mine = self.mine(found);
            let seeders = found.seeders();
            let mut names: Vec<&str> = vec![];
            for p in &found.platforms {
                if !names.contains(&p.source.as_str()) {
                    names.push(&p.source)
                }
            }
            let listed = format!("On {}", names.join(", "));
            let line = match (narrow, seeders, found.size()) {
                (false, ..) | (true, None, None) => listed,
                (true, None, Some(size)) => format!("{}, {}", bytes(size), names.join(", ")),
                (true, Some(n), None) => people(n),
                (true, Some(n), Some(size)) => {
                    format!("{}, {}", bytes(size), people(n).to_lowercase())
                }
            };
            let figures = (!narrow).then(|| {
                let figure = |words: String, tint, width| {
                    text(words)
                        .size(14)
                        .color(tint)
                        .width(width)
                        .align_x(iced::Right)
                };
                row![
                    figure(found.size().map(bytes).unwrap_or_default(), SOFT, 90),
                    figure(seeders.map(people).unwrap_or_default(), INK, 150),
                ]
                .spacing(12)
                .into()
            });
            let emblem = match mine {
                Some(item) => self.drawn(item, false),
                None => Swarm {
                    id: swarm::seed(&found.name) ^ 2,
                    seed: swarm::seed(&found.name),
                    lights: seeders.unwrap_or(0),
                    ..Default::default()
                },
            };
            let (line, open) = match mine {
                Some(item) => (self.state(item), Message::OpenMine(item.id.clone())),
                None => ((line, SOFT), Message::Open(found.clone())),
            };
            self.entry(
                emblem,
                found.name.clone(),
                line,
                figures,
                None,
                open,
                narrow,
            )
        });
        page.push(self.list(column(rows).spacing(2))).into()
    }

    /// Something out there, with every way to get it.
    fn out<'a>(&'a self, out: &'a Out, narrow: bool) -> Element<'a, Message> {
        let found = &out.found;
        let seeders = found.seeders();
        let swarm = found.swarm();
        let mut ways = column![].spacing(8);
        let have = self.mine(found);
        if let Some(item) = have {
            ways = ways.push(plain(
                "In your library",
                Some(Message::OpenMine(item.id.clone())),
            ));
        }
        let picked: Option<(usize, u64)> = match &out.files {
            Some(Ok(files)) => Some(
                files
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| !out.skip.contains(i))
                    .fold((0, 0), |(n, size), (_, f)| (n + 1, size + f.1)),
            ),
            _ => None,
        };
        let mut buttons = vec![];
        if found.repo.is_some() && !matches!(out.files, Some(Err(_))) {
            let (label, ready) = match picked {
                Some((n, size)) => (format!("Get from Hugging Face, {}", bytes(size)), n > 0),
                None => ("Get from Hugging Face".into(), false),
            };
            buttons.push(solid(label, ready.then_some(Message::Get(Way::Repo))));
        }
        if found.file.is_some() {
            buttons.push(solid("Download", Some(Message::Get(Way::File))));
        }
        if let Some((_, seeds)) = &swarm {
            let label = match seeds {
                Some(n) => format!("Get from the swarm, {}", people(*n).to_lowercase()),
                None => "Get from the swarm".into(),
            };
            let press = Some(Message::Get(Way::Swarm));
            buttons.push(if buttons.is_empty() {
                solid(label, press)
            } else {
                plain(label, press)
            });
        }
        if have.is_none() {
            ways = if narrow {
                buttons.into_iter().fold(ways, |c, b| c.push(b))
            } else {
                ways.push(row(buttons).spacing(10))
            };
        }
        let line = match (&swarm, seeders, out.asking) {
            (_, Some(n), _) => people(n),
            (None, None, 1..) => "Asking your sources who has it".into(),
            (None, None, 0) if found.repo.is_some() => "No swarm found in your sources".into(),
            _ => String::new(),
        };
        let emblem = Swarm {
            id: swarm::seed(&found.name) ^ 3,
            seed: swarm::seed(&found.name),
            lights: seeders.unwrap_or(0),
            ..Default::default()
        };
        let mut facts = column![].spacing(5);
        for p in &found.platforms {
            let mut words = vec![];
            words.extend(p.seeds.map(|n| people(n).to_lowercase()));
            words.extend(p.size.map(bytes));
            words.extend(p.downloads.map(|n| format!("{} downloads", count(n))));
            if !words.is_empty() {
                facts = facts.push(
                    row![
                        text(&p.source).size(13).width(110),
                        text(words.join(", ")).size(13).color(SOFT),
                    ]
                    .spacing(10),
                );
            }
        }
        let files: Element<_> = match &out.files {
            None if found.repo.is_some() => {
                text("Reading the file list").size(13).color(SOFT).into()
            }
            None => space().into(),
            Some(Err(e)) => text(e).size(13).color(TROUBLE).into(),
            Some(Ok(files)) => {
                let all = out.skip.is_empty();
                let mut list = column![
                    checkbox(all)
                        .label(match picked {
                            Some((n, _)) if !all => format!("{n} of {} files", files.len()),
                            _ => format!("All {} files", files.len()),
                        })
                        .size(16)
                        .text_size(14)
                        .on_toggle(Message::PickAll)
                ]
                .spacing(10);
                for (i, (path, size)) in files.iter().enumerate().take(400) {
                    list = list.push(
                        row![
                            checkbox(!out.skip.contains(&i))
                                .label(path)
                                .size(16)
                                .text_size(14)
                                .width(Fill)
                                .on_toggle(move |on| Message::Pick(i, on)),
                            text(bytes(*size)).size(13).color(SOFT),
                        ]
                        .spacing(12)
                        .align_y(Center),
                    );
                }
                if files.len() > 400 {
                    let rest = format!("and {} more, following “All files”", files.len() - 400);
                    list = list.push(text(rest).size(13).color(SOFT));
                }
                list.into()
            }
        };
        self.spread(
            &found.name,
            emblem,
            (line, SOFT),
            column![ways, facts].spacing(20).into(),
            files,
            narrow,
        )
    }

    /// Something of yours.
    fn one<'a>(
        &'a self,
        item: &'a Item,
        files: Option<&'a Result<Vec<(String, u64)>, String>>,
        narrow: bool,
    ) -> Element<'a, Message> {
        let id = &item.id;
        let mut buttons = vec![
            self.action(item),
            plain("Open folder", Some(Message::Folder(item.root()))),
        ];
        if let Some(magnet) = item.magnet(&self.shares) {
            let fresh = self
                .copied
                .is_some_and(|t| t.elapsed() < Duration::from_secs(3));
            let label = if fresh { "Copied" } else { "Copy link" };
            buttons.push(plain(label, Some(Message::Copy(magnet))));
        }
        let mut under = column![row(buttons).spacing(8).wrap()].spacing(14);
        if self.wrong.contains_key(id) && item.status == Status::Here && item.swarm.is_some() {
            under = under.push(plain(
                "Start a new swarm for it",
                Some(Message::Share(id.clone(), true)),
            ));
        }
        if item.status == Status::Here && !self.shares.contains_key(id) {
            under = under.push(
                text("While you share, other people in the swarm can see your internet address.")
                    .size(13)
                    .color(SOFT),
            );
        }
        if let Some(run) = item
            .run(&self.runs)
            .filter(|_| item.status == Status::Getting)
        {
            let mut from: Vec<(String, u64)> = vec![];
            for source in run.run.jobs.iter().flat_map(|j| &j.sources) {
                let name = origin(&source.origin);
                match from.iter_mut().find(|(n, _)| *n == name) {
                    Some((_, n)) => *n += source.bytes,
                    None => from.push((name, source.bytes)),
                }
            }
            for (name, n) in from {
                under = under.push(
                    text(format!("{} from {name}", bytes(n)))
                        .size(13)
                        .color(SOFT),
                );
            }
        }
        under = under.push(
            text(item.place.display().to_string())
                .size(13)
                .color(SOFT)
                .wrapping(text::Wrapping::Glyph),
        );
        if !self.shares.contains_key(id) && item.status != Status::Getting {
            let sure = self.leaving.as_ref() == Some(id);
            let label = if sure {
                "Remove it, and keep the files"
            } else {
                "Remove from library"
            };
            under = under.push(plain(label, Some(Message::Remove(id.clone()))));
        }
        let list: Element<_> = match files {
            Some(Ok(files)) if item.status == Status::Here => {
                let mut list = column![].spacing(9);
                for (path, size) in files.iter().take(400) {
                    list = list.push(
                        row![
                            text(path)
                                .size(14)
                                .width(Fill)
                                .wrapping(text::Wrapping::WordOrGlyph),
                            text(bytes(*size)).size(13).color(SOFT)
                        ]
                        .spacing(12),
                    );
                }
                if files.len() > 400 {
                    let rest = format!("and {} smaller files", files.len() - 400);
                    list = list.push(text(rest).size(13).color(SOFT));
                }
                list.into()
            }
            Some(Err(e)) => text(e).size(13).color(TROUBLE).into(),
            _ => space().into(),
        };
        self.spread(
            &item.name,
            self.drawn(item, true),
            self.state(item),
            under.into(),
            list,
            narrow,
        )
    }

    fn spread<'a>(
        &self,
        name: &'a str,
        emblem: Swarm,
        line: (String, iced::Color),
        under: Element<'a, Message>,
        files: Element<'a, Message>,
        narrow: bool,
    ) -> Element<'a, Message> {
        let title = text(name)
            .size(if narrow { 22 } else { 28 })
            .font(STRONG)
            .wrapping(text::Wrapping::WordOrGlyph);
        let state = text(line.0).size(15).color(line.1);
        let back = plain("Back", Some(Message::Back));
        if narrow {
            let page = column![
                back,
                container(self.emblem(emblem, 230.)).center_x(Fill),
                title,
                state,
                under,
                space().height(4),
                files,
            ]
            .spacing(12);
            return self.list(page);
        }
        let words = column![
            back,
            space().height(4),
            title,
            state,
            under,
            space().height(8),
            files
        ]
        .spacing(14)
        .width(Fill);
        row![
            self.list(words),
            container(self.emblem(emblem, 400.)).padding([10, 0])
        ]
        .spacing(36)
        .into()
    }

    fn settings(&self, narrow: bool) -> Element<'_, Message> {
        let wide = if narrow {
            Fill
        } else {
            iced::Length::Fixed(640.)
        };
        let input = |hint: &'static str, value: &str, on: fn(String) -> Message| {
            text_input(hint, value)
                .on_input(on)
                .size(15)
                .padding([10, 14])
                .style(|_, status| field(status))
        };
        let title = |t: &'static str| text(t).size(20).font(STRONG);
        let note = |t: &'static str| text(t).size(13).color(SOFT);
        let mut sources = column![
            title("Sources"),
            note("Searches go only to the ones switched on, and only when you search or open Discover."),
        ]
        .spacing(8);
        for (i, s) in self.sources.iter().enumerate() {
            sources = sources.push(
                row![
                    checkbox(s.enabled)
                        .size(18)
                        .on_toggle(move |on| Message::Toggle(i, on)),
                    column![
                        text(&s.name).size(15),
                        text(&s.endpoint).size(13).color(SOFT)
                    ]
                    .spacing(2)
                    .width(Fill),
                    plain("Remove", Some(Message::Drop(i))),
                ]
                .spacing(12)
                .align_y(Center),
            );
        }
        let kind = pick_list(KINDS, Some(self.draft.1), Message::Sort)
            .text_size(15)
            .padding([10, 14])
            .style(|_, _| {
                let field = field(text_input::Status::Active);
                pick_list::Style {
                    text_color: INK,
                    placeholder_color: SOFT,
                    handle_color: SOFT,
                    background: field.background,
                    border: field.border,
                }
            });
        let address = input("https://", &self.draft.2, Message::Address).on_submit(Message::Add);
        let name = input("Name", &self.draft.0, Message::Name);
        let add = solid(
            "Add",
            (!self.draft.2.trim().is_empty()).then_some(Message::Add),
        );
        let adding: Element<_> = if narrow {
            column![kind, name, address, add].spacing(8).into()
        } else {
            row![kind, name.width(150), address, add]
                .spacing(8)
                .align_y(Center)
                .into()
        };
        let changed = self.folder.trim() != self.desk.folder.display().to_string()
            || self.trackers.trim() != self.desk.trackers.join(" ");
        self.list(
            column![
                sources.push(adding),
                column![
                    title("Save into"),
                    input("/full/path", &self.folder, Message::SaveTo).on_submit(Message::SaveSettings),
                ]
                .spacing(8),
                column![
                    title("Trackers for new swarms"),
                    note("Where a swarm you start announces itself. Leave it empty and people find it by its link."),
                    input("udp://", &self.trackers, Message::Trackers).on_submit(Message::SaveSettings),
                ]
                .spacing(8),
                solid("Save", changed.then_some(Message::SaveSettings)),
            ]
            .spacing(32)
            .width(wide),
        )
    }
}

/// One window per library, so two never write over each other.
fn claim(state: &std::path::Path) -> Result<std::fs::File> {
    std::fs::create_dir_all(state)?;
    let file = std::fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(state.join("desk.lock"))?;
    fs2::FileExt::try_lock_exclusive(&file).context("Synkrisis is already open")?;
    Ok(file)
}

async fn listing(what: &str) -> Result<Vec<(String, u64)>> {
    let endpoint = hub::endpoint()?;
    let reference = match hub::parse_short(what) {
        Some(reference) => reference,
        None => {
            hub::parse_url(&reqwest::Url::parse(what)?, &endpoint)?.context("not a repository")?
        }
    };
    let plan = hub::Hub::new(endpoint)?.resolve(reference, &[]).await?;
    ensure!(!plan.files.is_empty(), "the repository is empty");
    let mut files: Vec<_> = plan.files.into_iter().map(|f| (f.path, f.size)).collect();
    files.sort_by_key(|f| std::cmp::Reverse(f.1));
    Ok(files)
}
