use super::*;
use iced::widget::{column, mouse_area, responsive};
use std::collections::HashMap;
use synkrisis::pieces::{Map, Supply};
#[path = "dashboard.rs"]
mod dashboard;
use dashboard::{home, raw, reports, summary};
const SKY: Color = Color::from_rgb(0.43, 0.73, 1.);
const EMPTY: Color = Color::from_rgb(0.18, 0.225, 0.30);
const ROW: f32 = 38.;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Target {
    Queue(u64),
    Run(u32, u64),
    Torrent(String),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Tab {
    #[default]
    Overview,
    Files,
    Sources,
    Speed,
    Report,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Filter {
    #[default]
    Home,
    All,
    History,
    Stopped,
    Active,
    Seeding,
    Paused,
    Issues,
    Done,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Sort {
    #[default]
    Queue,
    Name,
    State,
    Progress,
    Size,
    Down,
    Up,
    Eta,
    Uploaded,
}
#[derive(Clone, Debug)]
pub enum Action {
    Select(Target),
    Review(Target),
    Report(usize),
    Panel(Tab),
    Find(String),
    Filter(Filter),
    Sort(Sort),
    Scroll(usize),
    Close,
}
#[derive(Default)]
pub struct Inspector {
    target: Option<Target>,
    pub cell: Option<usize>,
    tab: Tab,
    filter: Filter,
    sort: Sort,
    reverse: bool,
    query: String,
    first: usize,
    expanded: Option<usize>,
    samples: HashMap<Target, Sample>,
    history: VecDeque<u64>,
    uploads: VecDeque<u64>,
}
struct Sample {
    when: Instant,
    bytes: u64,
    sent: u64,
    down: u64,
    up: u64,
}
enum Origin<'a> {
    Cli(&'a runs::Listed),
    Queue(Vec<&'a Row>),
    Torrent(Option<&'a TorrentRecord>, Option<&'a sharing::Share>),
}
struct Entry<'a> {
    key: Target,
    name: String,
    path: String,
    origin: Origin<'a>,
    state: &'static str,
    group: Filter,
    bytes: u64,
    total: Option<u64>,
    sent: u64,
    down: u64,
    up: u64,
}
fn basename(p: &Path) -> String {
    p.file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned()
}
fn label(j: &Row) -> (&'static str, Filter) {
    use Filter::*;
    match j.status {
        Status::Queued => ("Queued", Active),
        Status::Paused => ("Paused", Paused),
        Status::Pausing => ("Pausing", Paused),
        Status::Failed => ("Failed", Issues),
        Status::Completed => ("Completed", Done),
        Status::Running => match j.progress.as_ref().map(|p| p.phase) {
            Some(Phase::Seeding) => ("Seeding", Seeding),
            Some(Phase::Verifying) => ("Verifying", Active),
            Some(Phase::Transferring) => ("Downloading", Active),
            _ => ("Connecting", Active),
        },
    }
}
impl<'a> Entry<'a> {
    fn cli(l: &'a runs::Listed) -> Self {
        use runs::State::*;
        let r = &l.run;
        let has = |s| r.jobs.iter().any(|j| j.state == s);
        let (state, group) = if l.interrupted {
            ("Interrupted", Filter::Issues)
        } else if has(Transferring) && !r.finished {
            ("Downloading", Filter::Active)
        } else if has(Verifying) {
            ("Verifying", Filter::Active)
        } else if has(Failed) {
            ("Failed", Filter::Issues)
        } else if has(Seeding) {
            ("Seeding", Filter::Seeding)
        } else if has(Cancelled) {
            ("Cancelled", Filter::Stopped)
        } else if r.finished || r.jobs.iter().all(|j| j.state == Done) {
            ("Completed", Filter::Done)
        } else {
            ("Preparing", Filter::Active)
        };
        let path = common(r.jobs.iter().map(|j| j.destination.as_path()));
        Self {
            key: Target::Run(r.pid, r.started),
            name: r.name.clone(),
            path,
            origin: Origin::Cli(l),
            state,
            group,
            bytes: r.bytes(),
            total: r.total(),
            sent: r.jobs.iter().map(|j| j.uploaded_bytes).sum(),
            down: if l.interrupted || r.finished {
                0
            } else {
                r.bytes_per_second()
            },
            up: 0,
        }
    }
    fn queue(id: u64, jobs: Vec<&'a Row>) -> Self {
        let path = common(jobs.iter().map(|j| j.destination.as_path()));
        let name = if jobs.len() == 1 {
            basename(&jobs[0].destination)
        } else {
            format!("{}  ·  {} files", basename(Path::new(&path)), jobs.len())
        };
        let (state, group) = jobs
            .iter()
            .map(|j| label(j))
            .min_by_key(|(s, f)| match f {
                Filter::Issues => 3,
                Filter::Active if *s == "Downloading" => 1,
                Filter::Active => 2,
                Filter::Paused => 4,
                Filter::Seeding => 5,
                _ => 5,
            })
            .unwrap();
        let total = jobs
            .iter()
            .map(|j| j.progress.as_ref().and_then(|p| p.total).or(j.length))
            .sum();
        let bytes = jobs
            .iter()
            .map(|j| {
                j.progress.as_ref().map(|p| p.bytes).unwrap_or_else(|| {
                    if j.status == Status::Completed {
                        j.length.unwrap_or(0)
                    } else {
                        0
                    }
                })
            })
            .sum();
        let sent = jobs
            .iter()
            .filter_map(|j| j.progress.as_ref())
            .map(|p| p.uploaded_bytes)
            .sum();
        Self {
            key: Target::Queue(id),
            name,
            path,
            origin: Origin::Queue(jobs),
            state,
            group,
            bytes,
            total,
            sent,
            down: 0,
            up: 0,
        }
    }
    fn torrent(rec: Option<&'a TorrentRecord>, share: Option<&'a sharing::Share>) -> Self {
        let (state, group) = match share {
            Some(s) if s.ready => ("Seeding", Filter::Seeding),
            Some(_) => ("Starting", Filter::Active),
            None => ("Cataloged", Filter::Done),
        };
        let (hash, path) = if let Some(s) = share {
            (&s.hash, &s.directory)
        } else {
            let r = rec.unwrap();
            (&r.info_hash, &r.directory)
        };
        Self {
            key: Target::Torrent(hash.clone()),
            name: rec
                .map(|r| r.name.clone())
                .unwrap_or_else(|| basename(path)),
            path: path.display().to_string(),
            origin: Origin::Torrent(rec, share),
            state,
            group,
            bytes: 0,
            total: rec.map(|r| r.total_bytes),
            sent: share
                .map(|s| s.uploaded)
                .or_else(|| rec.map(|r| r.uploaded_bytes))
                .unwrap_or(0),
            down: 0,
            up: 0,
        }
    }
    fn pct(&self) -> Option<f32> {
        if matches!(self.origin, Origin::Torrent(..)) {
            return None;
        }
        self.total
            .filter(|t| *t > 0)
            .map(|t| (self.bytes as f64 / t as f64).min(1.) as f32)
    }
    fn left(&self) -> Option<u64> {
        self.total?
            .saturating_sub(self.bytes)
            .checked_div(self.down)
    }
    fn color(&self) -> Color {
        match self.group {
            Filter::Issues => DANGER,
            Filter::Seeding => ACCENT,
            Filter::Paused => WARNING,
            Filter::Active => SKY,
            _ => TEXT_MUTED,
        }
    }
    fn count(&self) -> usize {
        match &self.origin {
            Origin::Queue(j) => j.len(),
            Origin::Cli(l) => l.run.jobs.len(),
            _ => 0,
        }
    }
    fn swarm(&self) -> String {
        let map = match &self.origin {
            Origin::Queue(j) if j.len() == 1 => {
                j[0].progress.as_ref().and_then(|p| p.piece_map.as_ref())
            }
            Origin::Cli(l) if l.run.jobs.len() == 1 => l.run.jobs[0].piece_map.as_ref(),
            _ => None,
        };
        if let Some(Map {
            supply: Supply::Swarm { connected, seeds },
            ..
        }) = map
        {
            format!("{seeds} / {connected}")
        } else {
            "—".into()
        }
    }
}
fn common<'a>(mut paths: impl Iterator<Item = &'a Path>) -> String {
    let mut root = paths.next().unwrap_or(Path::new(""));
    for p in paths {
        while !p.starts_with(root) {
            let Some(parent) = root.parent() else {
                return "Multiple locations".into();
            };
            root = parent
        }
    }
    root.display().to_string()
}
fn entries(app: &Desktop, tab: NavTab) -> Vec<Entry<'_>> {
    let mut result = vec![];
    let mut groups = std::collections::BTreeMap::<_, Vec<_>>::new();
    for j in &app.snapshot.jobs {
        if tab == NavTab::Library && j.status != Status::Completed {
            continue;
        }
        if tab == NavTab::Sharing && !(j.sharing_enabled && j.status == Status::Running) {
            continue;
        }
        groups.entry(j.batch.unwrap_or(j.id)).or_default().push(j);
    }
    result.extend(groups.into_iter().rev().map(|(id, j)| Entry::queue(id, j)));
    for l in &app.runs {
        if l.run.name.starts_with("seed:") && !l.run.jobs.iter().any(|j| j.error.is_some()) {
            continue;
        }
        let e = Entry::cli(l);
        if tab == NavTab::Transfers
            || (tab == NavTab::Sharing
                && (e.group == Filter::Seeding || l.run.name.starts_with("seed:")))
        {
            result.push(e)
        }
    }
    let mut catalog: HashMap<_, _> = app.catalog.iter().map(|r| (&r.info_hash, r)).collect();
    for s in &app.shares {
        result.push(Entry::torrent(catalog.remove(&s.hash), Some(s)))
    }
    if tab == NavTab::Library {
        result.extend(
            app.catalog
                .iter()
                .filter(|r| catalog.contains_key(&r.info_hash))
                .map(|r| Entry::torrent(Some(r), None)),
        )
    }
    result
}
fn window(first: usize, height: f32, len: usize) -> std::ops::Range<usize> {
    let visible = (height / ROW).ceil() as usize;
    let start = first.min(len.saturating_sub(visible));
    start.saturating_sub(5)..(start + visible + 5).min(len)
}
impl Inspector {
    pub fn reset(&mut self) {
        self.query.clear();
        self.filter = Filter::Home;
        self.first = 0;
        self.select(None)
    }
    pub(super) fn select(&mut self, key: Option<Target>) {
        self.target = key;
        self.cell = None;
        self.tab = Tab::Overview;
        self.history.clear();
        self.uploads.clear();
        self.expanded = None
    }
    pub fn update(app: &mut Desktop, a: Action) -> Task<Message> {
        let d = &mut app.inspector;
        let sorting = matches!(a, Action::Sort(_));
        match a {
            Action::Scroll(n) => {
                d.first = n;
                return Task::none();
            }
            Action::Panel(t) => {
                d.expanded = None;
                d.tab = t;
                d.cell = None;
                return Task::none();
            }
            Action::Close => {
                d.select(None);
                app.confirm = None;
                return Task::none();
            }
            Action::Report(i) => {
                d.expanded = if d.expanded == Some(i) { None } else { Some(i) };
                return Task::none();
            }
            Action::Review(k) => {
                d.select(Some(k));
                d.tab = Tab::Report;
                app.confirm = None;
                return Task::none();
            }
            Action::Select(k) => {
                d.select(Some(k));
                if d.filter == Filter::Issues {
                    d.tab = Tab::Report
                }
                app.confirm = None;
                return Task::none();
            }
            Action::Find(q) => d.query = q,
            Action::Filter(f) => d.filter = f,
            Action::Sort(s) => {
                d.reverse = if d.sort == s {
                    !d.reverse
                } else {
                    s != Sort::Name
                };
                d.sort = s
            }
        }
        if !sorting {
            d.select(None)
        }
        d.first = 0;
        app.confirm = None;
        iced::widget::operation::snap_to("queue", iced::widget::operation::RelativeOffset::START)
    }
    fn sorted<'a>(&self, app: &'a Desktop) -> Vec<Entry<'a>> {
        let mut rows = entries(app, app.active_tab);
        let q = self.query.to_lowercase();
        rows.retain(|e| {
            self.filter.includes(e)
                && (q.is_empty()
                    || e.name.to_lowercase().contains(&q)
                    || e.path.to_lowercase().contains(&q)
                    || matches!(&e.key,Target::Torrent(h) if h.contains(&q)))
        });
        for e in &mut rows {
            if let Some(sample) = self.samples.get(&e.key) {
                if matches!(e.origin, Origin::Queue(_)) {
                    e.down = sample.down
                }
                e.up = sample.up
            }
        }
        use Sort::*;
        match self.sort {
            Queue => rows.sort_by_key(|e| match e.group {
                Filter::Active => 0,
                Filter::Issues => 1,
                Filter::Paused => 2,
                Filter::Seeding => 3,
                _ => 4,
            }),
            Name => rows.sort_by_cached_key(|e| e.name.to_lowercase()),
            State => rows.sort_by_key(|e| e.state),
            Size => rows.sort_by_key(|e| e.total),
            Down => rows.sort_by_key(|e| e.down),
            Up => rows.sort_by_key(|e| e.up),
            Eta => rows.sort_by_key(Entry::left),
            Uploaded => rows.sort_by_key(|e| e.sent),
            Progress => rows.sort_by_key(|e| e.pct().map(|p| (p * 10000.) as u32)),
        }
        if self.reverse {
            rows.reverse()
        }
        rows
    }
    pub fn refresh(app: &mut Desktop) {
        let t = Instant::now();
        let mut samples = HashMap::new();
        for e in entries(app, NavTab::Transfers) {
            let mut s = Sample {
                when: t,
                bytes: e.bytes,
                sent: e.sent,
                down: e.down,
                up: 0,
            };
            if let Some(prev) = app.inspector.samples.get(&e.key) {
                let dt = t.duration_since(prev.when).as_secs_f64().max(0.001);
                if matches!(e.origin, Origin::Queue(_)) {
                    s.down = (e.bytes.saturating_sub(prev.bytes) as f64 / dt) as u64
                }
                s.up = (e.sent.saturating_sub(prev.sent) as f64 / dt) as u64;
            }
            samples.insert(e.key, s);
        }
        app.inspector.samples = samples;
        if !matches!(
            app.active_tab,
            NavTab::Transfers | NavTab::Library | NavTab::Sharing
        ) {
            return;
        }
        let Some(k) = &app.inspector.target else {
            return;
        };
        let selected = app
            .inspector
            .sorted(app)
            .into_iter()
            .find(|e| &e.key == k)
            .map(|e| (e.down, e.up, e.needs_review()));
        let d = &mut app.inspector;
        if let Some((down, up, problem)) = selected {
            if d.tab == Tab::Report && !problem {
                d.tab = Tab::Overview;
                d.expanded = None
            }
            for (h, n) in [(&mut d.history, down), (&mut d.uploads, up)] {
                if h.len() >= HISTORY_SAMPLES {
                    h.pop_front();
                }
                h.push_back(n);
            }
        } else {
            d.select(None);
            app.confirm = None
        }
    }
    pub fn footer(&self, app: &Desktop) -> Element<'static, Message> {
        let down = self.samples.values().map(|s| s.down).sum();
        let up = self.samples.values().map(|s| s.up).sum();
        container(
            row![
                text(format!("↓  {}/s", human(down))).color(SKY).size(13),
                text(format!("↑  {}/s", human(up))).color(ACCENT).size(13),
                space().width(Fill),
                text(format!(
                    "{} seed workers    /    {} catalog records",
                    app.shares.len(),
                    app.catalog.len()
                ))
                .size(12)
                .color(TEXT_MUTED)
            ]
            .spacing(22),
        )
        .padding([7, 3])
        .into()
    }
    pub fn view<'a>(&'a self, app: &'a Desktop) -> Element<'a, Message> {
        responsive(move |size| {
            let rows = self.sorted(app);
            let wide = size.width > 1050.;
            let compact = size.width < 930.;
            let dashboard = app.active_tab == NavTab::Transfers;
            let landing = dashboard && self.filter == Filter::Home && self.query.is_empty();
            let filter = if !dashboard && self.filter == Filter::Home {
                Filter::All
            } else {
                self.filter
            };
            let mut tools = row![].spacing(3).align_y(iced::Center);
            if !dashboard {
                tools = tools.push(text(format!("{}", rows.len())).size(20))
            }
            for (f, title) in [
                (Filter::Home, "Overview"),
                (Filter::Active, "Active"),
                (Filter::Issues, "Issues"),
                (Filter::Paused, "Paused"),
                (Filter::Seeding, "Seeding"),
                (Filter::History, "History"),
                (Filter::All, "All"),
            ] {
                if app.active_tab == NavTab::Library
                    && !matches!(f, Filter::All | Filter::Seeding | Filter::History)
                {
                    continue;
                }
                if app.active_tab == NavTab::Sharing
                    && matches!(f, Filter::Home | Filter::History | Filter::Paused)
                {
                    continue;
                }
                let name = if f == Filter::Issues && dashboard {
                    let n = entries(app, NavTab::Transfers)
                        .iter()
                        .filter(|e| e.needs_review())
                        .count();
                    if n > 0 {
                        format!("Issues  {n}")
                    } else {
                        title.into()
                    }
                } else {
                    title.into()
                };
                tools = tools.push(chip(&name, filter == f, Action::Filter(f)));
            }
            let selected = rows.iter().find(|r| Some(&r.key) == self.target.as_ref());
            tools = tools.push(space().width(Fill)).push(
                text_input(
                    if compact {
                        "Find transfers"
                    } else {
                        "Find name, path or hash"
                    },
                    &self.query,
                )
                .size(13)
                .width(if compact { 142 } else { 236 })
                .padding(8)
                .on_input(|s| Message::Desk(Action::Find(s))),
            );
            if !self.query.is_empty() {
                tools = tools.push(chip("Clear", false, Action::Find(String::new())))
            }
            let detail_h = if let Some(e) = selected {
                let desired = if self.tab == Tab::Overview && e.brief() && !e.needs_review() {
                    165.
                } else if self.tab == Tab::Report && self.expanded.is_none() {
                    245.
                } else {
                    (size.height * 0.48).clamp(210., 396.)
                };
                desired.min((size.height - 145.).max(0.))
            } else {
                0.
            };
            if landing {
                let head = self.head(wide, compact, false);
                let mut stack = column![
                    container(tools).height(45),
                    home(&rows, wide, compact, head, self.target.as_ref())
                ]
                .spacing(4);
                if let Some(e) = selected
                    && detail_h > 0.
                {
                    stack = stack.push(
                        container(self.detail(e, app))
                            .height(detail_h)
                            .width(Fill)
                            .padding([10, 16])
                            .style(card_style),
                    );
                }
                return stack.width(Fill).height(Fill).into();
            }
            let simple = dashboard && matches!(self.filter, Filter::History | Filter::Issues);
            let list_h = (size.height - detail_h - 90.).max(38.);
            let range = window(self.first, list_h, rows.len());
            let inventory = app.active_tab != NavTab::Transfers;
            let mut body = column![space().height(range.start as f32 * ROW)];
            for e in &rows[range.clone()] {
                body = body.push(if simple {
                    summary(e, self.filter, selected.is_some_and(|s| s.key == e.key))
                } else {
                    table_row(
                        e,
                        selected.is_some_and(|s| s.key == e.key),
                        wide,
                        compact,
                        inventory,
                    )
                })
            }
            body = body.push(space().height((rows.len() - range.end) as f32 * ROW));
            let table: Element<_> = if rows.is_empty() {
                let hint = if filter != Filter::All || !self.query.is_empty() {
                    "No matches. Clear the search or choose All."
                } else {
                    match app.active_tab {
                        NavTab::Sharing => {
                            "No live shares. Select a torrent in Library to start sharing."
                        }
                        NavTab::Library => {
                            "Completed queue items and cataloged torrents appear here."
                        }
                        _ => "No transfers yet. Use + New or explore your sources in Discover.",
                    }
                };
                container(text(hint).size(15).color(TEXT_MUTED))
                    .center(Fill)
                    .into()
            } else {
                scrollable(body.width(Fill))
                    .height(Fill)
                    .id("queue")
                    .on_scroll(|vp| {
                        Message::Desk(Action::Scroll((vp.absolute_offset().y / ROW) as usize))
                    })
                    .into()
            };
            let mut stack = column![
                container(tools).height(45),
                if simple {
                    dashboard::summary_header(self.filter, rows.len())
                } else {
                    self.head(wide, compact, inventory)
                },
                table
            ]
            .spacing(3);
            if detail_h > 0.
                && let Some(e) = selected
            {
                stack = stack.push(
                    container(self.detail(e, app))
                        .height(detail_h)
                        .width(Fill)
                        .padding([10, 16])
                        .style(card_style),
                );
            }
            stack.width(Fill).height(Fill).into()
        })
        .into()
    }
    fn head(&self, wide: bool, compact: bool, inventory: bool) -> Element<'static, Message> {
        use Sort::*;
        let h = |s, title: &str, w: Length| {
            button(
                text(format!(
                    "{title}{}",
                    if s != self.sort {
                        ""
                    } else if self.reverse {
                        " ↓"
                    } else {
                        " ↑"
                    }
                ))
                .size(12)
                .color(if s == self.sort { ACCENT } else { TEXT_MUTED }),
            )
            .padding(0)
            .width(w)
            .style(button::text)
            .on_press(Message::Desk(Action::Sort(s)))
        };
        let mut line = row![
            h(Name, "NAME", Fill),
            h(State, "STATE", 110.into()),
            h(Size, "SIZE", 92.into())
        ]
        .spacing(8)
        .align_y(iced::Center);
        line = if inventory {
            line.push(h(Uploaded, "UPLOADED", 130.into()))
        } else {
            line.push(h(
                Progress,
                "PROGRESS",
                if compact { 118.into() } else { 166.into() },
            ))
        };
        if !inventory {
            line = line.push(h(Down, "DOWN", 102.into()))
        }
        line = line.push(h(Up, "UP", 98.into()));
        if !compact && !inventory {
            line = line.push(h(Eta, "ETA", 60.into()))
        }
        if wide {
            line = line.push(
                text(if inventory { "SCOPE" } else { "SEEDS / CONN." })
                    .size(12)
                    .color(TEXT_MUTED)
                    .width(112),
            )
        }
        container(line)
            .padding(iced::Padding::from([0, 16]).right(24))
            .height(33)
            .center_y(33)
            .style(subcard_style)
            .into()
    }
    fn detail(&self, e: &Entry<'_>, app: &Desktop) -> Element<'static, Message> {
        let mut tabs = row![].spacing(4).align_y(iced::Center);
        for (t, name) in [
            (Tab::Overview, "Overview".into()),
            (Tab::Files, format!("Files   {}", e.count())),
            (Tab::Sources, "Sources".into()),
            (Tab::Speed, "Speed".into()),
        ] {
            if t != Tab::Files || e.count() > 0 {
                tabs = tabs.push(chip(&name, self.tab == t, Action::Panel(t)))
            }
        }
        if e.needs_review() {
            tabs = tabs.push(chip(
                "Report",
                self.tab == Tab::Report,
                Action::Panel(Tab::Report),
            ));
        }
        tabs = tabs.push(space().width(Fill));
        if let Origin::Queue(j) = &e.origin
            && j.len() == 1
        {
            tabs = tabs.push(actions(j[0]))
        }
        if let Origin::Torrent(r, s) = &e.origin {
            if let Some(s) = s {
                tabs = tabs.push(
                    button(text("Stop sharing").size(13))
                        .style(danger_button)
                        .on_press(Message::StopSeed((*s).clone())),
                )
            } else if let Some(r) = r
                && r.directory.is_absolute()
                && r.torrent_path.as_ref().is_some_and(|p| p.is_absolute())
                && app.refresh_error.is_none()
            {
                tabs = tabs.push(
                    button("Share…")
                        .style(primary_button)
                        .on_press(Message::Confirm(Some(r.info_hash.clone()))),
                )
            }
        }
        tabs = tabs.push(chip("Close", false, Action::Close));
        let mut content = column![
            row![
                text(e.name.clone()).size(19).width(Fill),
                text(e.state).color(e.color()).size(14)
            ]
            .align_y(iced::Center)
        ]
        .spacing(11);
        if let Origin::Torrent(Some(r), None) = &e.origin
            && app.confirm.as_ref() == Some(&r.info_hash)
            && let Some(path) = &r.torrent_path
        {
            content=content.push(text(format!("Share {} with network peers? Uploads continue in the background after closing the app, subject to saved limits.",e.path)).color(WARNING)).push(row![button("Start sharing").style(primary_button).on_press(Message::StartSeed(path.clone(),r.directory.clone(),r.info_hash.clone())),button("Cancel").style(ghost_button).on_press(Message::Confirm(None))].spacing(6));
        }
        let mut files = files(e);
        match self.tab {
            Tab::Report => {
                content = content.push(reports(e, &files, self.expanded));
            }
            Tab::Overview if e.brief() => {
                let f = &files[0];
                let check = if f.verified { "   ·   Verified" } else { "" };
                content = content
                    .push(
                        text(format!("{} / {}{check}", human(e.bytes), units(e.total)))
                            .size(14)
                            .color(SKY),
                    )
                    .push(
                        row![
                            text(e.path.clone()).size(13).color(TEXT_MUTED).width(Fill),
                            copy("path", e.path.clone())
                        ]
                        .align_y(iced::Center),
                    );
                if f.done
                    && let Some(info) = &f.error
                {
                    content = content.push(text(info.clone()).size(12).color(ACCENT))
                }
            }
            Tab::Overview => {
                if !files.is_empty() {
                    content = content.push(coverage(&files, self.cell, e));
                }
                let reused = files.iter().map(|f| f.reused).sum::<u64>();
                let verified = files.iter().filter(|f| f.verified).count();
                let elapsed = if let Origin::Cli(l) = e.origin {
                    eta(l.run.updated.saturating_sub(l.run.started))
                } else {
                    "—".into()
                };
                let done = files.iter().filter(|f| f.done).count();
                let n = files.len();
                let (first, second, third) = if let Origin::Torrent(_, s) = e.origin {
                    (
                        vec![("Size", units(e.total)), ("Worker", scope(e).into())],
                        vec![("Uploaded", human(e.sent)), ("Upload rate", rate(e.up))],
                        vec![
                            (
                                "Network",
                                s.map_or("—", |s| if s.loopback { "Localhost" } else { "Network" })
                                    .into(),
                            ),
                            ("Status", e.state.into()),
                        ],
                    )
                } else {
                    (
                        vec![
                            (
                                "Downloaded",
                                format!("{} / {}", human(e.bytes), units(e.total)),
                            ),
                            ("Down speed", rate(e.down)),
                            ("Elapsed", elapsed),
                        ],
                        vec![
                            (
                                "Remaining",
                                units(e.total.map(|t| t.saturating_sub(e.bytes))),
                            ),
                            ("Time left", e.left().map(eta).unwrap_or("—".into())),
                            ("Reused", human(reused)),
                        ],
                        vec![
                            ("Uploaded", human(e.sent)),
                            ("Up speed", rate(e.up)),
                            (
                                "Files",
                                if matches!(e.origin, Origin::Queue(_)) {
                                    format!("{done}/{n} done")
                                } else {
                                    format!("{done}/{n} done   ·   {verified} verified")
                                },
                            ),
                        ],
                    )
                };
                content = content.push(row![facts(first), facts(second), facts(third)].spacing(22));
                content = content.push(
                    row![
                        text(e.path.clone()).size(13).color(TEXT_MUTED).width(Fill),
                        copy("path", e.path.clone())
                    ]
                    .align_y(iced::Center),
                );
                if !matches!(e.origin, Origin::Torrent(..)) {
                    let peak = self.history.iter().copied().max().unwrap_or_default();
                    let ratio = if e.bytes > 0 {
                        format!("{:.3}", e.sent as f64 / e.bytes as f64)
                    } else {
                        "—".to_owned()
                    };
                    let pieces: u64 = files
                        .iter()
                        .filter_map(|f| f.map)
                        .map(|m| m.count as u64)
                        .sum();
                    let mirrors = files
                        .iter()
                        .filter_map(|f| match &f.map?.supply {
                            Supply::Ranges { mirrors, .. } => Some(*mirrors),
                            _ => None,
                        })
                        .max();
                    let source = if let Some(n) = mirrors {
                        format!("Up to {n} mirrors per file")
                    } else {
                        format!("Seeds / connections    {}", e.swarm())
                    };
                    content=content.push(row![text(format!("{pieces} mapped pieces     /     {source}     /     Share ratio    {ratio}")).width(Fill).size(12).color(TEXT_MUTED),text(format!("Peak down    {}",rate(peak))).size(12).color(SKY)]);
                    if self.history.len() > 1 {
                        content = content.push(throughput_chart(&self.history, peak, 32.))
                    }
                }
                if e.needs_review() {
                    content = content.push(chip(
                        &format!("{}  ·  Review", e.issue_label()),
                        false,
                        Action::Panel(Tab::Report),
                    ))
                }
            }
            Tab::Files => {
                files.sort_by_key(|f| (!f.failed, std::cmp::Reverse(f.total)));
                for (idx, f) in files.into_iter().enumerate() {
                    let mut line = row![
                        text(f.path.clone()).size(13).width(Fill),
                        text(format!("{} / {}", human(f.bytes), units(f.total)))
                            .size(13)
                            .width(156),
                        text(f.state.clone())
                            .size(13)
                            .color(if f.failed { DANGER } else { SKY })
                            .width(100)
                    ]
                    .align_y(iced::Center)
                    .spacing(8);
                    if let Some(j) = f.row {
                        line = line.push(actions(j))
                    }
                    if f.error.is_some() {
                        line = line.push(chip(
                            "Details",
                            self.expanded == Some(idx),
                            Action::Report(idx),
                        ))
                    }
                    content = content.push(line);
                    if self.expanded == Some(idx) {
                        content = content.push(raw(&f))
                    }
                }
            }
            Tab::Sources => {
                content = content.push(source_list(e, &files));
            }
            Tab::Speed => {
                for (label, h) in [("Download", &self.history), ("Upload", &self.uploads)] {
                    let peak = h.iter().max().copied().unwrap_or_default();
                    content = content
                        .push(
                            text(format!(
                                "{label}    {}    /    Peak {}    ·    {} samples since selection",
                                rate(*h.back().unwrap_or(&0)),
                                rate(peak),
                                h.len()
                            ))
                            .size(13),
                        )
                        .push(throughput_chart(h, peak, 58.));
                }
            }
        }
        if let Origin::Torrent(rec, _) = e.origin
            && let Target::Torrent(hash) = &e.key
        {
            let mut line = row![
                text(hash.clone()).size(12).color(TEXT_MUTED).width(Fill),
                copy("hash", hash.clone())
            ]
            .align_y(iced::Center)
            .spacing(5);
            if let Some(r) = rec
                && !r.magnet.is_empty()
            {
                line = line.push(copy("magnet", r.magnet.clone()))
            }
            content = content.push(line);
        }
        column![
            tabs,
            scrollable(content.padding(iced::Padding::default().right(14))).height(Fill)
        ]
        .spacing(10)
        .into()
    }
}
fn scope(e: &Entry<'_>) -> &'static str {
    match e.origin {
        Origin::Torrent(_, Some(s)) if s.background => "Background",
        Origin::Torrent(_, Some(_)) => "Foreground",
        Origin::Torrent(..) => "Catalog",
        Origin::Cli(_) => "CLI",
        _ => "Desktop",
    }
}
fn units(n: Option<u64>) -> String {
    n.map(human).unwrap_or_else(|| "—".into())
}
fn rate(n: u64) -> String {
    if n == 0 {
        "—".into()
    } else {
        format!("{}/s", human(n))
    }
}
fn chip(name: &str, on: bool, a: Action) -> Element<'static, Message> {
    button(text(name.to_owned()).size(13))
        .style(nav_button_style(on))
        .padding([7, 10])
        .on_press(Message::Desk(a))
        .into()
}
fn copy(label: &str, value: String) -> Element<'static, Message> {
    button(text(format!("Copy {label}")).size(12))
        .style(ghost_button)
        .on_press(Message::CopyText(label.into(), value))
        .into()
}
fn facts(items: Vec<(&'static str, String)>) -> Element<'static, Message> {
    let mut c = column![].width(Fill).spacing(6);
    for (name, v) in items {
        c = c.push(row![
            text(name).size(13).color(TEXT_MUTED).width(101),
            text(v).size(13).color(TEXT_PRIMARY)
        ])
    }
    c.into()
}
fn table_row(
    e: &Entry<'_>,
    active: bool,
    wide: bool,
    compact: bool,
    inventory: bool,
) -> Element<'static, Message> {
    let color = e.color();
    let cell = |s: String, w: f32, c| {
        text(s)
            .size(13)
            .width(w)
            .color(c)
            .wrapping(iced::widget::text::Wrapping::None)
    };
    let mut line = row![
        container(
            text(e.name.clone())
                .size(14)
                .color(TEXT_PRIMARY)
                .wrapping(iced::widget::text::Wrapping::None)
        )
        .width(Fill)
        .clip(true),
        cell(e.state.into(), 110., color),
        cell(units(e.total), 92., TEXT_PRIMARY)
    ]
    .spacing(8)
    .align_y(iced::Center);
    if inventory {
        line = line.push(cell(human(e.sent), 130., ACCENT))
    } else {
        let p = e.pct();
        line = line
            .push(
                row![
                    progress_bar(0.0..=1., p.unwrap_or(0.))
                        .girth(6)
                        .style(bar_style(color)),
                    cell(
                        p.map(|v| format!("{:.1}%", 100. * v)).unwrap_or("—".into()),
                        55.,
                        color
                    )
                ]
                .spacing(7)
                .align_y(iced::Center)
                .width(if compact { 118 } else { 166 }),
            )
            .push(cell(rate(e.down), 102., SKY));
    }
    line = line.push(cell(rate(e.up), 98., ACCENT));
    if !compact && !inventory {
        line = line.push(cell(
            e.left().map(eta).unwrap_or_else(|| "—".into()),
            60.,
            TEXT_MUTED,
        ))
    }
    if wide {
        line = line.push(cell(
            if inventory {
                scope(e).into()
            } else {
                e.swarm()
            },
            112.,
            TEXT_MUTED,
        ))
    }
    button(
        row![
            container(space())
                .width(3)
                .height(ROW)
                .style(move |_| container::Style::default().background(if active {
                    color
                } else {
                    Color::TRANSPARENT
                })),
            space().width(13),
            line
        ]
        .align_y(iced::Center),
    )
    .padding(iced::Padding::default().right(24))
    .width(Fill)
    .height(ROW)
    .clip(true)
    .style(move |_, status| button::Style {
        background: Some(Background::Color(if active {
            Color::from_rgb8(32, 56, 82)
        } else if matches!(status, button::Status::Hovered) {
            BG_SUBCARD
        } else {
            BG_CARD
        })),
        ..Default::default()
    })
    .on_press(Message::Desk(if e.group == Filter::Issues {
        Action::Review(e.key.clone())
    } else {
        Action::Select(e.key.clone())
    }))
    .into()
}
struct File<'a> {
    path: String,
    state: String,
    done: bool,
    failed: bool,
    total: Option<u64>,
    bytes: u64,
    reused: u64,
    verified: bool,
    error: Option<String>,
    map: Option<&'a Map>,
    sources: &'a [synkrisis::SourceProgress],
    row: Option<&'a Row>,
}
fn files<'a>(e: &Entry<'a>) -> Vec<File<'a>> {
    match &e.origin {
        Origin::Cli(l) => l
            .run
            .jobs
            .iter()
            .map(|j| File {
                path: j.destination.display().to_string(),
                state: format!("{:?}", j.state),
                failed: j.state == runs::State::Failed,
                done: j.state == runs::State::Done,
                total: j.total,
                bytes: j.bytes,
                reused: j.reused_bytes,
                verified: j.verified == Some(true),
                error: j.error.clone(),
                map: j.piece_map.as_ref().filter(|m| m.valid()),
                sources: &j.sources,
                row: None,
            })
            .collect(),
        Origin::Queue(jobs) => jobs
            .iter()
            .map(|j| {
                let p = j.progress.as_ref();
                let total = p.and_then(|p| p.total).or(j.length);
                let done = j.status == Status::Completed;
                File {
                    path: j.destination.display().to_string(),
                    state: label(j).0.into(),
                    done,
                    failed: j.status == Status::Failed,
                    total,
                    bytes: p
                        .map(|p| p.bytes)
                        .unwrap_or_else(|| if done { total.unwrap_or(0) } else { 0 }),
                    reused: p.map_or(0, |p| p.reused_bytes),
                    verified: false,
                    error: if j.needs_source && matches!(j.status, Status::Paused | Status::Failed)
                    {
                        Some(format!(
                            "Enter a fresh URL in New to resume. {}",
                            j.detail.as_deref().unwrap_or_default()
                        ))
                    } else {
                        j.detail.clone()
                    },
                    map: p.and_then(|p| p.piece_map.as_ref()).filter(|m| m.valid()),
                    sources: p.map_or(&[][..], |p| &p.sources),
                    row: Some(j),
                }
            })
            .collect(),
        _ => vec![],
    }
}
fn actions(j: &Row) -> Element<'static, Message> {
    let mut c = row![].spacing(6);
    let b = |s: &'static str, m| button(text(s).size(13)).style(ghost_button).on_press(m);
    if matches!(j.status, Status::Queued | Status::Running) {
        c = c.push(b("Pause", Message::Pause(j.id)))
    }
    if j.status == Status::Running && j.sharing_enabled {
        c = c.push(b("Stop sharing", Message::StopSharing(j.id)))
    }
    if matches!(j.status, Status::Paused | Status::Failed) {
        c = c.push(b("Resume", Message::Resume(j.id)))
    }
    if !matches!(j.status, Status::Pausing | Status::Running) {
        c = c.push(b("Remove from queue", Message::Remove(j.id)).style(danger_button))
    }
    c.into()
}
#[derive(Clone, Copy, Default)]
struct Bin {
    local: f64,
    peer: f64,
    known: f64,
    weight: f64,
}
// Compress ordered file / piece spans onto one byte axis. A missing map
// contributes its file's average density, never a fictitious received prefix.
fn bins(files: &[File], total: u64) -> Vec<Bin> {
    let n = if files.len() == 1 {
        files[0].map.map_or(1, |m| m.local.len())
    } else {
        112
    };
    let mut bins = vec![Bin::default(); n];
    let mut base = 0u64;
    for f in files {
        let len = f.total.unwrap_or(0);
        if len == 0 {
            continue;
        }
        let mut add = |lo: u64, hi: u64, local: f64, peer: Option<f64>| {
            let start = (base + lo) as f64 * n as f64 / total as f64;
            let end = (base + hi) as f64 * n as f64 / total as f64;
            for i in start.floor() as usize..(end.ceil() as usize).min(n) {
                let w = end.min((i + 1) as f64) - start.max(i as f64);
                let b = &mut bins[i];
                b.local += local * w;
                b.weight += w;
                if let Some(v) = peer {
                    b.peer += v * w;
                    b.known += w;
                }
            }
        };
        if let Some(m) = f
            .map
            .filter(|m| len.div_ceil(m.piece_bytes) == u64::from(m.count))
        {
            for (i, &have) in m.local.iter().enumerate() {
                let bounds = m.bounds(i);
                let remote = match &m.supply {
                    Supply::Swarm { seeds, .. } if *seeds > 0 => Some(1.),
                    Supply::Ranges { peer: Some(s), .. } if s.len() == m.local.len() => {
                        (s.as_bytes()[i] as char)
                            .to_digit(16)
                            .map(|v| v as f64 / 15.)
                    }
                    _ => None,
                };
                add(
                    bounds.start as u64 * m.piece_bytes,
                    (bounds.end as u64).saturating_mul(m.piece_bytes).min(len),
                    have as f64 / bounds.len() as f64,
                    remote,
                );
            }
        } else {
            add(0, len, (f.bytes as f64 / len as f64).min(1.), None)
        }
        base += len;
    }
    bins
}
fn coverage(files: &[File], focus: Option<usize>, e: &Entry<'_>) -> Element<'static, Message> {
    let Some(total) = e.total.filter(|t| *t > 0) else {
        return text("Waiting for file sizes   ·   Availability unknown")
            .size(13)
            .color(TEXT_MUTED)
            .into();
    };
    let bins = bins(files, total);
    let known = bins.iter().map(|b| b.known).sum::<f64>() / bins.len() as f64;
    let peer = bins.iter().map(|b| b.peer).sum::<f64>() / bins.len() as f64;
    let mut c = column![].spacing(7);
    for (remote, label, color) in [(false, "Downloaded", SKY), (true, "Availability", ACCENT)] {
        let mut cells = row![].spacing(2).width(Fill);
        for (i, b) in bins.iter().enumerate() {
            let level = if remote { b.peer } else { b.local };
            let bg = if remote && b.known < 0.00001 {
                BG_SUBCARD
            } else if level < 0.00001 {
                if remote && b.local < b.weight && b.known >= b.weight {
                    WARNING
                } else {
                    EMPTY
                }
            } else {
                Color {
                    a: 0.18 + 0.82 * level.min(1.) as f32,
                    ..color
                }
            };
            let border = if Some(i) == focus { 1. } else { 0. };
            let cell = container(space())
                .height(17)
                .width(Fill)
                .style(move |_| container::Style {
                    background: Some(bg.into()),
                    border: Border {
                        radius: 2.into(),
                        color: TEXT_PRIMARY,
                        width: border,
                    },
                    ..Default::default()
                });
            cells = cells.push(mouse_area(cell).on_enter(Message::Piece(Some(i))));
        }
        let value = if remote {
            if known == 0. {
                "Unknown".into()
            } else {
                format!("~ {:.1}%", peer * 100.)
            }
        } else {
            format!("{:.2}%", e.pct().unwrap_or_default() * 100.)
        };
        c = c.push(
            row![
                text(label).size(13).color(color).width(111),
                cells,
                text(value)
                    .size(13)
                    .color(color)
                    .width(86)
                    .align_x(iced::Right)
            ]
            .align_y(iced::Center),
        );
    }
    let mapped = files.iter().filter(|f| f.map.is_some()).count();
    let note = if let Some(i) = focus.filter(|&i| i < bins.len()) {
        let b = bins[i];
        format!(
            "{} – {}    /    {:.1}% local    /    {:.1}% with peer reports",
            human((total as f64 * i as f64 / bins.len() as f64) as u64),
            human((total as f64 * (i + 1) as f64 / bins.len() as f64) as u64),
            100. * b.local,
            100. * b.known
        )
    } else {
        let source = if known > 0. {
            "Peer snapshots   ·   amber = missing here and at reporting peer"
        } else {
            "No peer coverage reported"
        };
        if let [f] = files
            && let Some(m) = f.map
        {
            format!(
                "{} pieces × {}    /    {}    /    {source}",
                m.count,
                human(m.piece_bytes),
                if m.checked {
                    "Hash checked"
                } else {
                    "Local coverage"
                }
            )
        } else {
            format!(
                "{} files by size    /    {mapped} piece maps    ·    file averages elsewhere    /    {source}",
                files.len()
            )
        }
    };
    mouse_area(c.push(text(note).size(12).color(TEXT_MUTED)))
        .on_exit(Message::Piece(None))
        .into()
}
fn source_list(e: &Entry, files: &[File]) -> Element<'static, Message> {
    let mut sources = std::collections::BTreeMap::new();
    for f in files {
        for s in f.sources {
            *sources.entry((s.peer, s.origin.clone())).or_insert(0u64) += s.bytes
        }
    }
    let mut list = column![].spacing(8);
    if sources.is_empty() {
        list = list.push(
            text(format!(
                "Seeds / connected    {}      ·      No origin byte counts reported.",
                e.swarm()
            ))
            .size(14)
            .color(TEXT_MUTED),
        )
    }
    for ((peer, origin), n) in sources {
        let kind = if peer { "Peer" } else { "HTTP" };
        list = list.push(
            text(format!("{kind} {origin} · {n} bytes"))
                .size(14)
                .color(SKY),
        )
    }
    list.into()
}
#[cfg(test)]
pub fn file_actions(j: &Row) -> Element<'static, Message> {
    let e = Entry::queue(j.id, vec![j]);
    column![
        table_row(&e, true, true, false, false),
        actions(j),
        source_list(&e, &files(&e))
    ]
    .into()
}
#[cfg(test)]
pub fn check_run(l: &runs::Listed) {
    let e = Entry::cli(l);
    assert_eq!(e.name, "qwen");
    assert_eq!(e.down, 40_000_000);
    assert_eq!(e.total, Some(4_000_000_000));
    assert_eq!(e.bytes, 2_500_000_000);
    assert_eq!(e.left(), Some(37));
    let mut sim = iced_test::simulator(table_row(&e, true, true, false, false));
    assert!(sim.find("a.gguf").is_err());
    assert!(sim.find("40.0 MB/s").is_ok());
    sim.click("qwen").unwrap();
    assert!(matches!(
        sim.into_messages().next(),
        Some(Message::Desk(Action::Select(Target::Run(..))))
    ));
}
#[test]
fn bounded_window_and_weighted_summary() {
    for offset in [0, 100, 5000, 9999, 10001] {
        let r = window(offset, 380., 10000);
        assert!(r.len() <= 20 && r.end <= 10000)
    }
    let job = |name: &str, total, bytes| File {
        path: name.into(),
        state: String::new(),
        done: total == bytes,
        failed: false,
        total: Some(total),
        bytes,
        reused: 0,
        verified: false,
        error: None,
        map: None,
        sources: &[],
        row: None,
    };
    let b = bins(
        &[
            job(".gitattributes", 1600, 1600),
            job("weights", 10_000_000_000, 5_000_000_000),
        ],
        10_000_001_600,
    );
    assert!((b.iter().map(|x| x.local).sum::<f64>() / b.len() as f64 - 0.5).abs() < 0.000001);
    assert!(b.iter().all(|x| x.known == 0.));
}
#[test]
fn partial_peers_are_unknown_and_full_seeds_cover_short_last_piece() {
    let mut map = Map {
        count: 3,
        piece_bytes: 4,
        local: vec![1, 0, 1],
        checked: true,
        supply: Supply::Swarm {
            connected: 2,
            seeds: 0,
        },
    };
    let measure = |m: &Map| {
        let f = File {
            path: "sample".into(),
            state: "Downloading".into(),
            done: false,
            failed: false,
            total: Some(10),
            bytes: 6,
            reused: 0,
            verified: false,
            error: None,
            map: Some(m),
            sources: &[],
            row: None,
        };
        let bins = bins(&[f], 10);
        let avg = |get: fn(&Bin) -> f64| bins.iter().map(get).sum::<f64>() / bins.len() as f64;
        (avg(|b| b.local), avg(|b| b.known), avg(|b| b.peer))
    };
    let (local, known, _) = measure(&map);
    assert!((local - 0.6).abs() < 1e-6);
    assert_eq!(known, 0.);
    map.supply = Supply::Swarm {
        connected: 2,
        seeds: 1,
    };
    assert_eq!(measure(&map).2, 1.);
    map.supply = Supply::Ranges {
        mirrors: 2,
        peer: Some("0f0".into()),
    };
    assert!((measure(&map).2 - 0.4).abs() < 1e-6);
}
#[test]
fn selection_keeps_identity_when_rows_move() {
    let mut d = Inspector::default();
    d.select(Some(Target::Run(12, 456)));
    d.history.push_back(123);
    assert_ne!(d.target, Some(Target::Run(12, 789)));
    d.select(Some(Target::Queue(12)));
    assert!(d.history.is_empty());
    assert_eq!(d.tab, Tab::Overview);
}
