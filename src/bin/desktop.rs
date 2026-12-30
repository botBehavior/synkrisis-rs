#![cfg_attr(all(target_os = "windows", not(test)), windows_subsystem = "windows")]

#[path = "desktop/discover.rs"]
mod discover;
#[path = "desktop/inspector.rs"]
mod inspector;
use inspector::Inspector;
use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};
use synkrisis::sharing;

use anyhow::{Context, Result, ensure};
use clap::Parser;
use iced::{
    Background, Border, Color, Element, Fill, Length, Subscription, Task, Theme,
    widget::{
        button, checkbox, column, container, progress_bar, row, scrollable, space, text, text_input,
    },
};
use synkrisis::{
    Job, Options, Phase,
    control::{self, DesktopClient, Operation},
    manifest,
    queue::{Queue, Row, Snapshot, Status},
    registry::RegistryConfig,
    runs,
    torrent::{self, TorrentRecord},
};

#[derive(Parser)]
#[command(version, about = "Synkrisis desktop download queue")]
struct Arguments {
    /// Store the private queue in an explicit directory.
    #[arg(long, env = "SYNKRISIS_STATE_DIR")]
    state_dir: Option<PathBuf>,
    /// Opt into a private list of searchable indexes.
    #[arg(long)]
    discovery_sources: Option<PathBuf>,
    #[arg(long, hide = true)]
    serve: bool,
    /// Existing compatible desktop executable used to start the queue service.
    #[arg(long, hide = true)]
    queue_service: Option<PathBuf>,
}

#[derive(Default, Clone)]
struct Form {
    urls: String,
    destination: String,
    digest: String,
    peer_profile: String,
    /// A regex restricting a torrent source to matching files.
    only: String,
    batch: bool,
    metalink: bool,
}

/// Does a pasted source string name a torrent: a magnet link or a .torrent file?
fn is_torrent_source(source: &str) -> bool {
    source.starts_with("magnet:") || source.to_ascii_lowercase().ends_with(".torrent")
}

#[derive(Clone)]
struct LimitForm {
    requests: String,
    per_origin: String,
    buffers: String,
    piece: String,
    timeout: String,
    bandwidth: String,
}

#[derive(Debug, Clone, Copy)]
enum LimitField {
    Requests,
    PerOrigin,
    Buffers,
    Piece,
    Timeout,
    Bandwidth,
}

impl From<Options> for LimitForm {
    fn from(limits: Options) -> Self {
        Self {
            requests: limits.requests.to_string(),
            per_origin: limits.requests_per_origin.to_string(),
            buffers: limits.buffer_bytes.to_string(),
            piece: limits.piece_bytes.to_string(),
            timeout: limits.timeout.as_secs().to_string(),
            bandwidth: limits
                .bandwidth_bytes_per_second
                .map(|limit| limit.to_string())
                .unwrap_or_default(),
        }
    }
}

impl LimitForm {
    fn read(&self) -> Result<Options> {
        let bandwidth = self.bandwidth.trim();
        Ok(Options {
            requests: self
                .requests
                .trim()
                .parse()
                .context("invalid request limit")?,
            requests_per_origin: self
                .per_origin
                .trim()
                .parse()
                .context("invalid per-origin request limit")?,
            buffer_bytes: self
                .buffers
                .trim()
                .parse()
                .context("invalid buffer limit")?,
            piece_bytes: self.piece.trim().parse().context("invalid piece size")?,
            timeout: Duration::from_secs(self.timeout.trim().parse().context("invalid timeout")?),
            bandwidth_bytes_per_second: if bandwidth.is_empty() {
                None
            } else {
                Some(bandwidth.parse().context("invalid bandwidth limit")?)
            },
        })
    }

    fn value(&self, field: LimitField) -> &str {
        match field {
            LimitField::Requests => &self.requests,
            LimitField::PerOrigin => &self.per_origin,
            LimitField::Buffers => &self.buffers,
            LimitField::Piece => &self.piece,
            LimitField::Timeout => &self.timeout,
            LimitField::Bandwidth => &self.bandwidth,
        }
    }

    fn set(&mut self, field: LimitField, value: String) {
        *match field {
            LimitField::Requests => &mut self.requests,
            LimitField::PerOrigin => &mut self.per_origin,
            LimitField::Buffers => &mut self.buffers,
            LimitField::Piece => &mut self.piece,
            LimitField::Timeout => &mut self.timeout,
            LimitField::Bandwidth => &mut self.bandwidth,
        } = value;
    }

    fn input(&self, field: LimitField, label: &'static str) -> Element<'_, Message> {
        column![
            text(label).size(13),
            text_input("", self.value(field))
                .on_input(move |value| Message::EditLimit(field, value)),
        ]
        .spacing(4)
        .width(Fill)
        .into()
    }
}

const HISTORY_SAMPLES: usize = 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NavTab {
    Transfers,
    Library,
    Sharing,
    Discover,
    Telemetry,
    Registries,
    Engine,
}

#[derive(Debug, Clone, Copy)]
enum LimitPreset {
    Balanced,
    HighSpeed,
    TenGig,
}

struct Desktop {
    inspector: Inspector,
    client: Arc<DesktopClient>,
    root: PathBuf,
    /// Transfers started from the command line, read from their live status files.
    runs: Vec<runs::Listed>,
    polling: bool,
    changing: bool,
    snapshot: Snapshot,
    active_tab: NavTab,
    form: Form,
    show_add: bool,
    limits: LimitForm,
    registries: RegistryConfig,
    catalog: Vec<TorrentRecord>,
    shares: Vec<sharing::Share>,
    editor: discover::Editor,
    discovery_path: PathBuf,
    indexes: Vec<discover::Source>,
    order: discover::Order,
    seeded_only: bool,
    query: String,
    searching: bool,
    files: Option<(String, Vec<(String, String)>)>,
    /// Per-row selection state for the Discover file list.
    file_selected: Vec<bool>,
    /// The selected (name, url) rows behind a "Transfer selected" prefill, while
    /// the open add form still matches them.
    file_selection: Option<Vec<(String, String)>>,
    results: discover::Results,
    advanced: bool,
    confirm: Option<String>,
    refresh_error: Option<String>,
    notice_expanded: bool,
    hidden_notice: Option<String>,
    copied_notice: Option<String>,
    seed_seconds_input: String,
    seed_ratio_input: String,
    rate_history: VecDeque<u64>,
    last_sample: Instant,
    /// When the heavy file poll last ran, for the idle-tab backoff.
    last_poll: Instant,
    peak_rate: u64,
    error: Option<String>,
}

#[derive(Debug, Clone)]
enum Message {
    Desk(inspector::Action),
    Piece(Option<usize>),
    Tick,
    EditIndex(discover::Edit),
    OpenRecord(String),
    ReloadIndexes,
    Source(usize, bool),
    Order(discover::Order),
    Seeded(bool),
    Query(String),
    Search(bool),
    Inspect(String, String),
    FileList(String, Result<Vec<(String, String)>, String>),
    ToggleFile(usize),
    SelectAllFiles(bool),
    TransferSelected,
    Back,
    UseSource(String),
    Found(discover::Results),
    Advanced(bool),
    StopSeed(sharing::Share),
    Confirm(Option<String>),
    StartSeed(PathBuf, PathBuf, String),
    Started(Result<(), String>),
    Dismiss,
    ToggleNotice,
    DismissNotice,

    SelectTab(NavTab),
    Urls(String),
    Destination(String),
    Digest(String),
    PeerProfile(String),
    Only(String),
    Batch(bool),
    Metalink(bool),
    ToggleAdd,
    Add,
    Pause(u64),
    Resume(u64),
    Remove(u64),
    StopSharing(u64),
    Background(bool),
    ApplyPreset(LimitPreset),
    EditLimit(LimitField, String),
    SaveLimits,
    ToggleRegistry(String),
    ToggleSeedingDefault(bool),
    EditSeedSeconds(String),
    EditSeedRatio(String),
    SaveRegistries,
    CopyText(String, String),
    CliAccess(bool),
    Polled(
        Result<Snapshot, String>,
        Result<(Vec<runs::Listed>, Vec<TorrentRecord>, Vec<sharing::Share>), String>,
    ),
    Changed {
        result: Result<Snapshot, String>,
        clear_form: bool,
    },
}

fn main() -> Result<()> {
    // The Windows GUI binary also starts the private queue process. Set a
    // reasonable worker count so opening two windows does not oversubscribe.
    let arguments = Arguments::parse();
    let root = match arguments.state_dir {
        Some(root) => root,
        None => control::default_state_dir()?,
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    if arguments.serve {
        let queue = Queue::open(root.clone(), runtime.handle().clone(), Options::default())?;
        return runtime.block_on(control::serve(&root, queue));
    }

    let (client, snapshot) = runtime.block_on(open_desktop(
        root.clone(),
        arguments.queue_service.as_deref(),
    ))?;
    let client = Arc::new(client);
    let (initial_registries, load_error) = match RegistryConfig::load(&root) {
        Ok(config) => (config, None),
        Err(e) => {
            let mut config = RegistryConfig::default();
            for provider in &mut config.registries {
                provider.enabled = false
            }
            (
                config,
                Some(format!("Cannot read saved download mirrors. {e:#}")),
            )
        }
    };
    let discovery_path = arguments
        .discovery_sources
        .unwrap_or_else(|| root.join("discovery.json"));
    let (indexes, load_error) = match discover::load(&discovery_path) {
        Ok(rows) => (rows, load_error),
        Err(e) => (vec![], Some(format!("Discovery settings: {e}"))),
    };
    iced::application(
        move || {
            let registries = initial_registries.clone();
            let seed_seconds_input = registries
                .seeding
                .seed_seconds
                .map(|v| v.to_string())
                .unwrap_or_default();
            let seed_ratio_input = registries
                .seeding
                .seed_ratio_milli
                .map(|v| v.to_string())
                .unwrap_or_default();
            Desktop {
                inspector: Inspector::default(),
                runs: runs::list(&root).unwrap_or_default(),
                root: root.clone(),
                snapshot: snapshot.clone(),
                client: Arc::clone(&client),
                polling: false,
                changing: false,
                active_tab: NavTab::Transfers,
                form: Form::default(),
                show_add: false,
                limits: snapshot.settings.limits.unwrap_or_default().into(),
                registries,
                catalog: torrent::list_catalog(&root),
                shares: vec![],
                indexes: indexes.clone(),
                editor: Default::default(),
                discovery_path: discovery_path.clone(),
                order: Default::default(),
                seeded_only: false,
                query: String::new(),
                searching: false,
                files: None,
                file_selected: Vec::new(),
                file_selection: None,
                results: discover::Results::default(),
                advanced: false,
                confirm: None,
                refresh_error: None,
                notice_expanded: false,
                hidden_notice: None,
                copied_notice: None,
                seed_seconds_input,
                seed_ratio_input,
                rate_history: VecDeque::from(vec![0; HISTORY_SAMPLES]),
                last_sample: Instant::now(),
                last_poll: Instant::now(),
                peak_rate: 0,
                error: load_error.clone(),
            }
        },
        Desktop::update,
        Desktop::view,
    )
    .title("Synkrisis")
    .theme(Theme::Dark)
    .window(iced::window::Settings {
        size: iced::Size::new(1180., 820.),
        min_size: Some(iced::Size::new(860., 600.)),
        ..Default::default()
    })
    .subscription(Desktop::subscription)
    .run()
    .map_err(|error| anyhow::anyhow!("desktop window: {error}"))
}

async fn open_desktop(
    root: PathBuf,
    queue_service: Option<&Path>,
) -> Result<(DesktopClient, Snapshot)> {
    if let Ok(client) = DesktopClient::attach(root.clone()).await {
        let status = client.call(Operation::Status).await?;
        return Ok((client, status));
    }

    let mut child = start_service(&root, queue_service)?;
    let started = std::time::Instant::now();
    loop {
        if let Ok(client) = DesktopClient::attach(root.clone()).await {
            let status = client.call(Operation::Status).await?;
            // Reap a worker that exits while the window still owns a desktop lease.
            std::thread::spawn(move || {
                let _ = child.wait();
            });
            return Ok((client, status));
        }
        if started.elapsed() >= Duration::from_secs(6) {
            let status = child.try_wait()?;
            anyhow::bail!("could not start or connect to the desktop queue (worker: {status:?})");
        }
        tokio::time::sleep(Duration::from_millis(75)).await;
    }
}

fn start_service(root: &Path, queue_service: Option<&Path>) -> Result<Child> {
    let executable = match queue_service {
        Some(path) => {
            ensure!(path.is_absolute(), "queue service path must be absolute");
            path.to_owned()
        }
        None => std::env::current_exe()?,
    };
    let mut command = Command::new(executable);
    command
        .arg("--serve")
        .arg("--state-dir")
        .arg(root)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x00000008;
        command.creation_flags(DETACHED_PROCESS);
    }
    command.spawn().context("start desktop queue process")
}

impl Desktop {
    fn subscription(&self) -> Subscription<Message> {
        Subscription::batch([
            iced::time::every(Duration::from_millis(500)).map(|_| Message::Tick),
            iced::keyboard::listen().filter_map(|event| match event {
                iced::keyboard::Event::KeyPressed {
                    key: iced::keyboard::Key::Character(c),
                    modifiers,
                    ..
                } if modifiers.command() && c.as_str() == "n" => Some(Message::ToggleAdd),
                iced::keyboard::Event::KeyPressed {
                    key: iced::keyboard::Key::Named(iced::keyboard::key::Named::Escape),
                    ..
                } => Some(Message::Dismiss),
                _ => None,
            }),
        ])
    }

    fn update(&mut self, message: Message) -> Task<Message> {
        let task = match message {
            Message::Tick if !self.polling && !self.changing => {
                // The heavy poll re-reads every run, catalog and share file and
                // rebuilds the view. Keep it hot only while something moves or
                // the operator watches a live tab; quiet seeds and idle tabs
                // settle to 4 s.
                let busy = self.runs.iter().any(|listed| {
                    !listed.run.finished
                        && !listed.interrupted
                        && listed.run.jobs.iter().any(|job| {
                            !matches!(job.state, runs::State::Seeding | runs::State::Queued)
                        })
                });
                let watching = matches!(
                    self.active_tab,
                    NavTab::Transfers | NavTab::Sharing | NavTab::Telemetry
                );
                if !busy && !watching && self.last_poll.elapsed() < Duration::from_secs(4) {
                    return Task::none();
                }
                self.last_poll = Instant::now();
                self.polling = true;
                let client = Arc::clone(&self.client);
                let root = self.root.clone();
                return Task::perform(
                    async move {
                        let files = tokio::task::spawn_blocking(move || -> Result<_> {
                            Ok((
                                runs::list(&root)?,
                                torrent::read_catalog(&root)?,
                                sharing::list(&root)?,
                            ))
                        });
                        let state = client
                            .call(Operation::Status)
                            .await
                            .map_err(|e| format!("{e:#}"));
                        let index = files
                            .await
                            .map_err(|e| e.to_string())
                            .and_then(|r| r.map_err(|e| format!("{e:#}")));
                        (state, index)
                    },
                    |(state, index)| Message::Polled(state, index),
                );
            }
            Message::Desk(action) => return Inspector::update(self, action),
            Message::Piece(cell) => {
                self.inspector.cell = cell;
                return Task::none();
            }
            Message::ToggleNotice => {
                self.notice_expanded = !self.notice_expanded;
                return Task::none();
            }
            Message::DismissNotice => {
                if self.error.take().is_none() {
                    self.hidden_notice = self
                        .refresh_error
                        .clone()
                        .or_else(|| self.snapshot.notice.clone());
                }
                self.notice_expanded = false;
                return Task::none();
            }
            Message::Dismiss => {
                if self.notice_expanded {
                    self.notice_expanded = false;
                    return Task::none();
                }
                if self.confirm.is_none()
                    && !self.show_add
                    && self.error.is_none()
                    && self.copied_notice.is_none()
                {
                    self.inspector.select(None);
                }

                self.confirm = None;
                self.show_add = false;
                self.error = None;
                self.copied_notice = None;
                return Task::none();
            }
            Message::Order(order) => {
                self.order = order;
                return Task::none();
            }
            Message::Seeded(v) => {
                self.seeded_only = v;
                return Task::none();
            }
            Message::Source(i, v) => {
                if let Some(src) = self.indexes.get_mut(i) {
                    src.enabled = v;
                }
                return Task::none();
            }
            Message::EditIndex(edit) => {
                self.copied_notice = None;
                self.error = self
                    .edit_index(edit)
                    .err()
                    .map(|e| format!("Discovery settings: {e}"));
                return Task::none();
            }
            Message::OpenRecord(hash) => {
                self.active_tab = NavTab::Library;
                self.inspector.reset();
                self.show_add = false;
                let task = Inspector::update(self, inspector::Action::Find(hash.clone()));
                self.inspector
                    .select(Some(inspector::Target::Torrent(hash)));
                return task;
            }
            Message::ReloadIndexes => {
                match discover::load(&self.discovery_path) {
                    Ok(rows) => {
                        self.indexes = rows;
                        self.error = None;
                        self.results = Default::default()
                    }
                    Err(e) => {
                        self.indexes.clear();
                        self.error = Some(format!("Discovery settings: {e}"))
                    }
                }
                return Task::none();
            }
            Message::Query(query) => {
                self.query = query;
                return Task::none();
            }
            Message::Advanced(show) => {
                self.advanced = show;
                if !show {
                    self.form.digest.clear();
                    self.form.peer_profile.clear();
                    self.form.only.clear();
                }
                return Task::none();
            }
            Message::Inspect(id, url) => {
                if self.searching {
                    return Task::none();
                }
                self.searching = true;
                let label = format!(
                    "{}   /   {}",
                    id,
                    reqwest::Url::parse(&url)
                        .unwrap()
                        .host_str()
                        .unwrap_or_default()
                );
                return Task::perform(discover::files(url, id), move |r| {
                    Message::FileList(label, r.map_err(|e| e.to_string()))
                });
            }
            Message::FileList(label, rows) => {
                self.searching = false;
                match rows {
                    Ok(files) => {
                        self.file_selected = vec![false; files.len()];
                        self.file_selection = None;
                        self.files = Some((label, files));
                    }
                    Err(error) => self.error = Some(error),
                }
                return Task::none();
            }
            Message::ToggleFile(index) => {
                if let Some(selected) = self.file_selected.get_mut(index) {
                    *selected = !*selected;
                }
                return Task::none();
            }
            Message::SelectAllFiles(all) => {
                self.file_selected.fill(all);
                return Task::none();
            }
            Message::TransferSelected => {
                let Some((_, files)) = self.files.clone() else {
                    return Task::none();
                };
                let selected: Vec<(String, String)> = files
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| self.file_selected.get(*index).copied().unwrap_or(false))
                    .map(|(_, (name, url))| (name.clone(), url.clone()))
                    .collect();
                if selected.is_empty() {
                    self.error = Some("Select at least one file.".into());
                    return Task::none();
                }
                if !self.form.urls.is_empty()
                    || !self.form.destination.is_empty()
                    || !self.form.digest.is_empty()
                    || !self.form.peer_profile.is_empty()
                    || !self.form.only.is_empty()
                {
                    self.error = Some(
                        "A transfer draft is open. Finish it or copy these file links.".into(),
                    );
                    return Task::none();
                }
                self.form = Form {
                    urls: selected
                        .iter()
                        .map(|(_, url)| url.as_str())
                        .collect::<Vec<_>>()
                        .join(" "),
                    ..Default::default()
                };
                self.file_selection = Some(selected);
                if self.active_tab != NavTab::Transfers {
                    self.inspector.reset()
                }
                self.active_tab = NavTab::Transfers;
                self.show_add = true;
                return iced::widget::operation::focus("destination");
            }
            Message::Back => {
                self.files = None;
                self.file_selected.clear();
                self.file_selection = None;
                return Task::none();
            }
            Message::UseSource(url) => {
                if !self.form.urls.is_empty()
                    || !self.form.destination.is_empty()
                    || !self.form.digest.is_empty()
                    || !self.form.peer_profile.is_empty()
                {
                    self.error =
                        Some("A transfer draft is open. Finish it or copy this file link.".into());
                    return Task::none();
                }
                self.form = Form {
                    urls: url,
                    ..Default::default()
                };
                self.file_selected.clear();
                self.file_selection = None;
                if self.active_tab != NavTab::Transfers {
                    self.inspector.reset()
                }
                self.active_tab = NavTab::Transfers;
                self.show_add = true;
                return iced::widget::operation::focus("destination");
            }
            Message::Search(trending) => {
                if self.searching
                    || (!trending && self.query.trim().is_empty())
                    || !self.indexes.iter().any(|s| s.enabled)
                {
                    return Task::none();
                }
                self.searching = true;
                self.order = Default::default();
                return Task::perform(
                    discover::search(self.indexes.clone(), self.query.trim().into(), trending),
                    Message::Found,
                );
            }
            Message::Found(results) => {
                self.searching = false;
                self.results = results;
                return iced::widget::operation::snap_to(
                    "results",
                    iced::widget::operation::RelativeOffset::START,
                );
            }
            Message::Confirm(hash) => {
                self.confirm = hash;
                return Task::none();
            }
            Message::StartSeed(file, dir, hash) => {
                self.confirm = None;
                let root = self.root.clone();
                return Task::perform(
                    async move {
                        let bin = std::env::current_exe()
                            .map_err(|e| e.to_string())?
                            .with_file_name(format!("synkrisis{}", std::env::consts::EXE_SUFFIX));
                        let output = tokio::process::Command::new(bin)
                            .env("SYNKRISIS_STATE_DIR", root)
                            .env("SYNKRISIS_EXPECTED_HASH", hash)
                            .args(["seed", "--background"])
                            .arg(file)
                            .arg(dir)
                            .output()
                            .await
                            .map_err(|e| format!("Start seed: {e}"))?;
                        if output.status.success() {
                            Ok(())
                        } else {
                            Err(String::from_utf8_lossy(&output.stderr).into_owned())
                        }
                    },
                    Message::Started,
                );
            }
            Message::Started(result) => {
                match result {
                    Ok(()) => return self.update(Message::SelectTab(NavTab::Sharing)),
                    Err(e) => self.error = Some(e),
                }
                return Task::none();
            }
            Message::StopSeed(share) => {
                if let Err(e) = share.stop(&self.root) {
                    self.error = Some(e.to_string())
                }
                return Task::none();
            }
            Message::Tick => return Task::none(),
            Message::SelectTab(tab) => {
                self.active_tab = tab;
                self.inspector.reset();
                self.show_add = false;
                self.confirm = None;
                self.copied_notice = None;
                return iced::widget::operation::snap_to(
                    "queue",
                    iced::widget::operation::RelativeOffset::START,
                );
            }
            Message::Polled(result, index) => {
                self.polling = false;
                match index {
                    Ok((runs, catalog, shares)) => {
                        self.runs = runs;
                        self.catalog = catalog;
                        self.shares = shares;
                        self.refresh_error = None;
                    }
                    Err(e) => {
                        self.shares.clear();
                        self.refresh_error = Some(e)
                    }
                }
                if !self.changing {
                    match result {
                        Ok(snapshot) => self.snapshot = snapshot,
                        Err(error) => self.error = Some(error),
                    }
                }
                if self.hidden_notice.as_ref()
                    != self
                        .refresh_error
                        .as_ref()
                        .or(self.snapshot.notice.as_ref())
                {
                    self.hidden_notice = None;
                }
                Inspector::refresh(self);
                if self.last_sample.elapsed() >= Duration::from_millis(400) {
                    let rate: u64 = self
                        .runs
                        .iter()
                        .filter(|listed| {
                            !listed.run.finished
                                && !listed.interrupted
                                && !listed.run.name.starts_with("seed:")
                        })
                        .map(|listed| listed.run.bytes_per_second())
                        .sum();
                    self.peak_rate = self.peak_rate.max(rate);
                    if self.rate_history.len() >= HISTORY_SAMPLES {
                        self.rate_history.pop_front();
                    }
                    self.rate_history.push_back(rate);
                    self.last_sample = Instant::now();
                }
                return Task::none();
            }
            Message::Changed { result, clear_form } => {
                self.changing = false;
                match result {
                    Ok(snapshot) => {
                        self.snapshot = snapshot;
                        self.error = None;
                        if clear_form {
                            self.show_add = false;
                            self.advanced = false;
                            self.form.urls.clear();
                            self.form.destination.clear();
                            self.form.digest.clear();
                            self.form.peer_profile.clear();
                            self.form.only.clear();
                            self.file_selected.clear();
                            self.file_selection = None;
                        }
                    }
                    Err(error) => self.error = Some(error),
                }
                return Task::none();
            }
            Message::Urls(value) => {
                self.form.urls = value;
                return Task::none();
            }
            Message::Destination(value) => {
                self.form.destination = value;
                return Task::none();
            }
            Message::Digest(value) => {
                self.form.digest = value;
                return Task::none();
            }
            Message::PeerProfile(value) => {
                self.form.peer_profile = value;
                return Task::none();
            }
            Message::Only(value) => {
                self.form.only = value;
                return Task::none();
            }
            Message::Batch(value) => {
                self.form = Form {
                    batch: value,
                    ..Form::default()
                };
                return Task::none();
            }
            Message::Metalink(value) => {
                self.form.metalink = value;
                return Task::none();
            }
            Message::ToggleAdd => {
                if self.active_tab != NavTab::Transfers {
                    self.inspector.reset()
                }
                self.active_tab = NavTab::Transfers;
                self.show_add = !self.show_add;
                if self.show_add {
                    return iced::widget::operation::focus("source");
                }
                return Task::none();
            }
            Message::Add => self.add().map(|op| (op, true)),
            Message::Pause(id) => Ok((Operation::Pause { id }, false)),
            Message::Resume(id) => self.resume(id).map(|op| (op, false)),
            Message::StopSharing(id) => Ok((Operation::StopSharing { id }, false)),
            Message::Remove(id) => Ok((Operation::Remove { id }, false)),
            Message::ApplyPreset(preset) => {
                let options = match preset {
                    LimitPreset::Balanced => Options {
                        requests: 8,
                        requests_per_origin: 8,
                        buffer_bytes: 64 * 1024 * 1024,
                        piece_bytes: 4 * 1024 * 1024,
                        timeout: Duration::from_secs(30),
                        bandwidth_bytes_per_second: None,
                    },
                    LimitPreset::HighSpeed => Options {
                        requests: 32,
                        requests_per_origin: 32,
                        buffer_bytes: 256 * 1024 * 1024,
                        piece_bytes: 8 * 1024 * 1024,
                        timeout: Duration::from_secs(30),
                        bandwidth_bytes_per_second: None,
                    },
                    LimitPreset::TenGig => Options {
                        requests: 64,
                        requests_per_origin: 64,
                        buffer_bytes: 512 * 1024 * 1024,
                        piece_bytes: 16 * 1024 * 1024,
                        timeout: Duration::from_secs(30),
                        bandwidth_bytes_per_second: None,
                    },
                };
                self.limits = options.into();
                return Task::none();
            }
            Message::EditLimit(field, value) => {
                self.limits.set(field, value);
                return Task::none();
            }
            Message::SaveLimits => self
                .limits
                .read()
                .map(|limits| (Operation::SetLimits { limits }, false)),
            Message::ToggleRegistry(name) => {
                if let Some(entry) = self
                    .registries
                    .registries
                    .iter_mut()
                    .find(|entry| entry.name == name)
                {
                    entry.enabled = !entry.enabled;
                }
                return Task::none();
            }
            Message::ToggleSeedingDefault(enabled) => {
                self.registries.seeding.enabled = enabled;
                return Task::none();
            }
            Message::EditSeedSeconds(value) => {
                self.seed_seconds_input = value;
                return Task::none();
            }
            Message::EditSeedRatio(value) => {
                self.seed_ratio_input = value;
                return Task::none();
            }
            Message::SaveRegistries => {
                let secs = self.seed_seconds_input.trim();
                self.registries.seeding.seed_seconds = if secs.is_empty() {
                    None
                } else {
                    match secs.parse() {
                        Ok(value) => Some(value),
                        Err(error) => {
                            self.error = Some(format!("invalid seed seconds: {error}"));
                            return Task::none();
                        }
                    }
                };
                let ratio = self.seed_ratio_input.trim();
                self.registries.seeding.seed_ratio_milli = if ratio.is_empty() {
                    None
                } else {
                    match ratio.parse() {
                        Ok(value) => Some(value),
                        Err(error) => {
                            self.error = Some(format!("invalid seed ratio: {error}"));
                            return Task::none();
                        }
                    }
                };
                match self.registries.save(&self.root) {
                    Ok(()) => self.error = None,
                    Err(error) => self.error = Some(format!("{error:#}")),
                }
                return Task::none();
            }
            Message::CopyText(label, value) => {
                self.copied_notice = Some(format!("Copied {label} to clipboard"));
                return iced::clipboard::write(value);
            }
            Message::Background(enabled) => Ok((Operation::SetBackground { enabled }, false)),
            Message::CliAccess(enabled) => Ok((Operation::SetCliAccess { enabled }, false)),
        };
        if self.changing {
            return Task::none();
        }
        match task {
            Ok((operation, clear_form)) => {
                self.changing = true;
                let client = Arc::clone(&self.client);
                Task::perform(
                    async move {
                        client
                            .call(operation)
                            .await
                            .map_err(|error| format!("{error:#}"))
                    },
                    move |result| Message::Changed { result, clear_form },
                )
            }
            Err(error) => {
                self.error = Some(format!("{error:#}"));
                Task::none()
            }
        }
    }

    fn add(&self) -> Result<Operation> {
        ensure!(
            !self.form.destination.trim().is_empty(),
            "enter the destination path"
        );
        let destination = PathBuf::from(self.form.destination.trim());
        let only = self.form.only.trim().to_owned();
        let jobs = if self.form.batch {
            ensure!(
                only.is_empty(),
                "--only applies to a single-source transfer, not a batch"
            );
            let manifest_path = self.form.urls.trim();
            ensure!(!manifest_path.is_empty(), "enter the manifest path");
            let format = if self.form.metalink {
                manifest::Format::Metalink
            } else {
                manifest::Format::Json
            };
            let file = std::fs::File::open(manifest_path)?;
            let mut input = String::new();
            use std::io::Read;
            const LIMIT: u64 = 16 * 1024 * 1024;
            file.take(LIMIT + 1).read_to_string(&mut input)?;
            ensure!(input.len() as u64 <= LIMIT, "manifest exceeds 16 MiB");
            let root = destination
                .canonicalize()
                .context("batch output directory")?;
            let jobs = manifest::parse(&input, &root, format)?;
            for job in &jobs {
                manifest::prepare_parent(&root, &job.destination)?;
            }
            Ok(jobs)
        } else {
            let sources: Vec<reqwest::Url> = self
                .form
                .urls
                .split_whitespace()
                .map(str::parse)
                .collect::<Result<_, _>>()?;
            // A "Transfer selected" prefill that still matches the form: one job
            // per selected file under the destination directory — not one file
            // fetched from interchangeable mirrors.
            let selection = self
                .file_selection
                .as_ref()
                .filter(|selection| selection.len() > 1)
                .filter(|selection| {
                    selection
                        .iter()
                        .map(|(_, url)| url.as_str())
                        .eq(sources.iter().map(|url| url.as_str()))
                });
            if let Some(selection) = selection {
                ensure!(
                    destination.is_dir(),
                    "the selected files need an existing destination directory"
                );
                let root = destination.canonicalize()?;
                selection
                    .iter()
                    .map(|(name, url)| {
                        let target = root.join(name);
                        manifest::prepare_parent(&root, &target)?;
                        Ok(Job {
                            sources: vec![url.parse::<reqwest::Url>()?],
                            destination: target,
                            length: None,
                            sha256: None,
                            pieces: None,
                            peer: Default::default(),
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            } else {
                let digest = self.form.digest.trim();
                let mut job = Job {
                    sources,
                    destination,
                    length: None,
                    sha256: (!digest.is_empty()).then(|| digest.to_owned()),
                    pieces: None,
                    peer: Default::default(),
                };
                if !self.form.peer_profile.trim().is_empty() {
                    synkrisis::peer::Profile::read(std::path::Path::new(
                        self.form.peer_profile.trim(),
                    ))?
                    .apply(&mut job)?;
                }
                Ok(vec![job])
            }
        };
        let mut transfers: Vec<control::Transfer> = jobs?.into_iter().map(Into::into).collect();
        if !only.is_empty() {
            let torrent = transfers.iter().any(|transfer| {
                transfer
                    .sources
                    .iter()
                    .any(|source| is_torrent_source(source))
            });
            ensure!(
                torrent,
                "--only applies to torrent sources (magnet or .torrent)"
            );
            for transfer in &mut transfers {
                transfer.only = Some(only.clone());
            }
        }
        Ok(Operation::Add { jobs: transfers })
    }

    fn resume(&self, id: u64) -> Result<Operation> {
        let row = self
            .snapshot
            .jobs
            .iter()
            .find(|row| row.id == id)
            .context("job does not exist")?;
        let fresh = if row.needs_source {
            ensure!(
                !self.form.urls.trim().is_empty(),
                "enter a fresh source URL to resume"
            );
            Some(self.form.urls.trim().to_owned())
        } else {
            None
        };
        Ok(Operation::Resume { id, source: fresh })
    }

    fn view(&self) -> Element<'_, Message> {
        let active_rate: u64 = self
            .runs
            .iter()
            .filter(|listed| {
                !listed.run.finished && !listed.interrupted && !listed.run.name.starts_with("seed:")
            })
            .map(|listed| listed.run.bytes_per_second())
            .sum();
        let active_runs = self
            .runs
            .iter()
            .filter(|listed| {
                !listed.run.finished && !listed.interrupted && !listed.run.name.starts_with("seed:")
            })
            .count();
        let active_queue = self
            .snapshot
            .jobs
            .iter()
            .filter(|job| matches!(job.status, Status::Running | Status::Queued))
            .count();
        let mut nav = row![
            text("◈  SYNKRISIS").size(17).color(ACCENT),
            space().width(10)
        ]
        .spacing(3)
        .align_y(iced::Center);
        for (tab, label) in [
            (NavTab::Transfers, "Transfers"),
            (NavTab::Library, "Library"),
            (NavTab::Sharing, "Sharing"),
            (NavTab::Discover, "Discover"),
            (NavTab::Telemetry, "Activity"),
            (NavTab::Registries, "Sources"),
            (NavTab::Engine, "Settings"),
        ] {
            nav = nav.push(
                button(text(label).size(14))
                    .style(nav_button_style(self.active_tab == tab))
                    .padding([8, 9])
                    .on_press(Message::SelectTab(tab)),
            );
        }
        nav = nav.push(space().width(Fill)).push(
            button(text(if self.show_add { "Close" } else { "+  New" }).size(14))
                .style(primary_button)
                .padding([8, 14])
                .on_press(Message::ToggleAdd),
        );
        let mut main_col = column![container(nav).padding([9, 0])]
            .spacing(6)
            .width(Fill)
            .height(Fill);
        if let Some(error) = self.error.as_deref().or_else(|| {
            self.refresh_error
                .as_deref()
                .or(self.snapshot.notice.as_deref())
                .filter(|s| Some(*s) != self.hidden_notice.as_deref())
        }) {
            let headline = error
                .lines()
                .find(|s| !s.trim().is_empty())
                .unwrap_or("Operation failed")
                .trim();
            let short: String = headline.chars().take(92).collect();
            let extra = short.len() < error.len();
            let mut line = row![
                container(
                    text(if extra { format!("{short}…") } else { short })
                        .size(13)
                        .color(WARNING)
                        .wrapping(iced::widget::text::Wrapping::None)
                )
                .width(Fill)
                .clip(true)
            ]
            .align_y(iced::Center)
            .spacing(8);
            if extra {
                line = line.push(
                    button(
                        text(if self.notice_expanded {
                            "Hide details"
                        } else {
                            "Details"
                        })
                        .size(13),
                    )
                    .style(ghost_button)
                    .on_press(Message::ToggleNotice),
                )
            }
            line = line.push(
                button(text("Dismiss").size(13))
                    .style(ghost_button)
                    .on_press(Message::DismissNotice),
            );
            let mut notice = column![line].spacing(6);
            if extra && self.notice_expanded {
                notice = notice.push(scrollable(text(error).size(12)).height(92))
            }
            main_col = main_col.push(
                container(notice)
                    .padding([6, 12])
                    .style(subcard_style)
                    .width(Fill),
            );
        }

        if let Some(notice) = &self.copied_notice {
            main_col = main_col.push(text(notice).size(13).color(SUCCESS));
        }
        if self.show_add {
            main_col = main_col.push(self.view_composer());
        }

        let body: Element<'_, Message> = match self.active_tab {
            NavTab::Transfers | NavTab::Library | NavTab::Sharing => self.inspector.view(self),
            NavTab::Discover => self.view_discover(),
            NavTab::Telemetry => self.view_telemetry(active_rate, active_runs, active_queue),
            NavTab::Registries => self.view_registries(),
            NavTab::Engine => self.view_engine(),
        };
        main_col = main_col.push(container(body).height(Fill).width(Fill));
        main_col = main_col.push(self.inspector.footer(self));
        container(main_col)
            .padding([0, 16])
            .width(Fill)
            .height(Fill)
            .style(app_background)
            .into()
    }

    fn view_composer(&self) -> Element<'_, Message> {
        let add_form = if self.form.batch {
            column![
                row![
                    text_input("Manifest file path", &self.form.urls)
                        .id("source")
                        .on_input(Message::Urls),
                    checkbox(self.form.metalink)
                        .label("Metalink")
                        .on_toggle(Message::Metalink),
                ]
                .spacing(12)
                .align_y(iced::Center),
                text_input("Destination directory", &self.form.destination)
                    .on_input(Message::Destination),
            ]
            .spacing(8)
        } else {
            column![
                text_input(
                    "Paste a download URL or space-separated mirrors",
                    &self.form.urls
                )
                .id("source")
                .padding(11)
                .on_input(Message::Urls),
                text_input("Destination file path", &self.form.destination)
                    .id("destination")
                    .padding(11)
                    .on_input(Message::Destination)
                    .on_submit(Message::Add),
                checkbox(self.advanced)
                    .label("Checksum, peer profile and torrent only-regex")
                    .on_toggle(Message::Advanced),
            ]
            .extend(self.advanced.then(|| -> Element<'_, Message> {
                row![
                    text_input("SHA-256 digest", &self.form.digest).on_input(Message::Digest),
                    text_input("Peer profile path", &self.form.peer_profile)
                        .on_input(Message::PeerProfile),
                    text_input("Only files matching (regex, torrents)", &self.form.only)
                        .on_input(Message::Only)
                ]
                .spacing(10)
                .into()
            }))
            .spacing(8)
        };

        container(
            column![
                row![
                    text(if self.form.batch {
                        "Import batch manifest"
                    } else {
                        "New transfer"
                    })
                    .size(16)
                    .color(TEXT_PRIMARY)
                    .width(Fill),
                    checkbox(self.form.batch)
                        .label("Batch manifest")
                        .on_toggle(Message::Batch),
                ]
                .align_y(iced::Center),
                add_form,
                button(if self.form.batch {
                    "Import and start"
                } else {
                    "Add and start"
                })
                .style(primary_button)
                .padding([7, 16])
                .on_press_maybe(
                    (!self.form.urls.trim().is_empty()
                        && !self.form.destination.trim().is_empty()
                        && !self.changing)
                        .then_some(Message::Add)
                ),
            ]
            .spacing(10),
        )
        .padding(16)
        .width(Fill)
        .style(card_style)
        .into()
    }

    fn view_discover(&self) -> Element<'_, Message> {
        if let Some((label, files)) = &self.files {
            let any_selected = self.file_selected.iter().any(|selected| *selected);
            let selected_count = self
                .file_selected
                .iter()
                .filter(|selected| **selected)
                .count();
            let mut list = column![].spacing(6);
            for (index, (name, url)) in files.iter().enumerate() {
                let selected = self.file_selected.get(index).copied().unwrap_or(false);
                list = list.push(
                    container(
                        row![
                            checkbox(selected).on_toggle(move |_| Message::ToggleFile(index)),
                            text(name).size(14).width(Fill),
                            button("Copy link")
                                .style(ghost_button)
                                .on_press(Message::CopyText("file link".into(), url.clone())),
                            button("Get file…")
                                .style(primary_button)
                                .on_press(Message::UseSource(url.clone()))
                        ]
                        .align_y(iced::Center)
                        .spacing(8),
                    )
                    .padding(10)
                    .width(Fill)
                    .style(card_style),
                );
            }
            return column![button("Back to results").style(ghost_button).on_press(Message::Back),
                text(label).size(22),
                row![
                    button("Select all")
                        .style(ghost_button)
                        .on_press(Message::SelectAllFiles(true)),
                    button("Select none")
                        .style(ghost_button)
                        .on_press(Message::SelectAllFiles(false)),
                    button(if selected_count > 1 {
                        "Transfer selected files"
                    } else {
                        "Transfer selected"
                    })
                    .style(primary_button)
                    .on_press_maybe(any_selected.then_some(Message::TransferSelected)),
                    text(format!("{} files   /   Links use the provider’s reported revision. Choose a destination before starting.",files.len())).size(13).color(TEXT_MUTED),
                ]
                .spacing(8)
                .align_y(iced::Center),
                scrollable(list).height(Fill)].spacing(16).into();
        }
        self.catalog_view()
    }

    fn view_telemetry(
        &self,
        active_rate: u64,
        active_runs: usize,
        active_queue: usize,
    ) -> Element<'_, Message> {
        let avg_rate = {
            let non_zero: Vec<u64> = self
                .rate_history
                .iter()
                .copied()
                .filter(|&v| v > 0)
                .collect();
            if non_zero.is_empty() {
                0
            } else {
                non_zero.iter().sum::<u64>() / non_zero.len() as u64
            }
        };
        let total_moved: u64 = self
            .runs
            .iter()
            .map(|listed| listed.run.bytes())
            .sum::<u64>()
            + self
                .snapshot
                .jobs
                .iter()
                .filter_map(|job| job.progress.as_ref().map(|p| p.bytes))
                .sum::<u64>();
        let total_reused: u64 = self
            .runs
            .iter()
            .flat_map(|listed| listed.run.jobs.iter().map(|j| j.reused_bytes))
            .sum::<u64>()
            + self
                .snapshot
                .jobs
                .iter()
                .filter_map(|job| job.progress.as_ref().map(|p| p.reused_bytes))
                .sum::<u64>();

        let kpis = row![
            metric_card(
                "CURRENT",
                format!("{}/s", human(active_rate)),
                format!("{} active streams", active_runs + active_queue),
                ACCENT,
            ),
            metric_card(
                "PEAK OBSERVED",
                format!("{}/s", human(self.peak_rate)),
                format!("Avg {}/s", human(avg_rate)),
                SUCCESS,
            ),
            metric_card(
                "CHECKPOINT REUSE",
                human(total_reused),
                format!("{} total moved", human(total_moved)),
                TEXT_PRIMARY,
            ),
        ]
        .spacing(10)
        .width(Fill);

        let mut sources_col = column![].spacing(8).width(Fill);
        for listed in &self.runs {
            let status_txt = if listed.run.finished {
                "finished"
            } else if listed.interrupted {
                "interrupted"
            } else {
                "active"
            };
            sources_col = sources_col.push(
                container(
                    row![
                        text(&listed.run.name)
                            .size(13)
                            .color(TEXT_PRIMARY)
                            .width(Fill),
                        pill(
                            status_txt,
                            if listed.run.finished { SUCCESS } else { ACCENT }
                        ),
                        text(format!(
                            "{} · {}/s",
                            human(listed.run.bytes()),
                            human(listed.run.bytes_per_second())
                        ))
                        .size(13)
                        .color(TEXT_MUTED),
                    ]
                    .spacing(10)
                    .align_y(iced::Center),
                )
                .padding([10, 12])
                .width(Fill)
                .style(subcard_style),
            );
        }

        column![
            text("Activity").size(29).color(TEXT_PRIMARY),
            kpis,
            throughput_chart(&self.rate_history, self.peak_rate, 140.0),
            text("RECENT & ACTIVE SESSIONS").size(12).color(TEXT_MUTED),
            scrollable(sources_col).height(Fill),
        ]
        .spacing(14)
        .height(Fill)
        .into()
    }

    fn view_registries(&self) -> Element<'_, Message> {
        let mut reg_rows = column![].spacing(8);
        for entry in &self.registries.registries {
            let name = entry.name.clone();
            let mut info = column![
                row![
                    checkbox(entry.enabled)
                        .label(entry.name.as_str())
                        .on_toggle(move |_| Message::ToggleRegistry(name.clone())),
                    pill(
                        entry.kind.label(),
                        if entry.enabled { ACCENT } else { TEXT_MUTED }
                    ),
                    text(&entry.endpoint).size(12).color(TEXT_MUTED).width(Fill),
                ]
                .spacing(10)
                .align_y(iced::Center),
            ]
            .spacing(4);
            if !entry.relays.is_empty() {
                info = info.push(
                    text(format!("Relays: {}", entry.relays.join(", ")))
                        .size(11)
                        .color(TEXT_MUTED),
                );
            }
            reg_rows = reg_rows.push(
                container(info)
                    .padding([10, 12])
                    .width(Fill)
                    .style(subcard_style),
            );
        }

        let page = column![text("Sources & defaults").size(29)]
            .spacing(18)
            .push(
                container(
                    column![
                        text("Configured Providers").size(15).color(TEXT_PRIMARY),
                        reg_rows,
                    ]
                    .spacing(10),
                )
                .padding(16)
                .width(Fill)
                .style(card_style),
            )
            .push(
                container(
                    column![
                        text("Default Torrent Seeding Policy")
                            .size(15)
                            .color(TEXT_PRIMARY),
                        checkbox(self.registries.seeding.enabled)
                            .label("Seed torrents automatically after download")
                            .on_toggle(Message::ToggleSeedingDefault),
                        row![
                            column![
                                text("Seed duration (seconds, blank = unlimited)")
                                    .size(12)
                                    .color(TEXT_MUTED),
                                text_input("Unlimited", &self.seed_seconds_input)
                                    .on_input(Message::EditSeedSeconds),
                            ]
                            .spacing(4)
                            .width(Fill),
                            column![
                                text("Seed ratio (milli, 1000 = 1.0x)")
                                    .size(12)
                                    .color(TEXT_MUTED),
                                text_input("Unlimited", &self.seed_ratio_input)
                                    .on_input(Message::EditSeedRatio),
                            ]
                            .spacing(4)
                            .width(Fill),
                        ]
                        .spacing(12),
                        button("Save registries & seeding policy")
                            .style(primary_button)
                            .padding([8, 16])
                            .on_press(Message::SaveRegistries),
                    ]
                    .spacing(12),
                )
                .padding(16)
                .width(Fill)
                .style(card_style),
            );

        scrollable(page).height(Fill).into()
    }

    fn view_engine(&self) -> Element<'_, Message> {
        let idle = self.snapshot.jobs.iter().all(|job| {
            !matches!(
                job.status,
                Status::Running | Status::Pausing | Status::Queued
            )
        });

        let preset_card = |preset: LimitPreset, title: &'static str, spec: &'static str| {
            button(
                column![
                    text(title).size(14).color(TEXT_PRIMARY),
                    text(spec).size(12).color(TEXT_MUTED),
                ]
                .spacing(4),
            )
            .width(Fill)
            .padding(12)
            .style(ghost_button)
            .on_press(Message::ApplyPreset(preset))
        };

        scrollable(
            column![
                text("Settings").size(29).color(TEXT_PRIMARY),
                text("Desktop queue").size(17),
                checkbox(self.snapshot.settings.background)
                    .label("Continue desktop transfers after closing")
                    .on_toggle(Message::Background),
                checkbox(self.snapshot.settings.cli_access)
                    .label("Allow CLI control of the desktop queue")
                    .on_toggle(Message::CliAccess),
                text("Transfer limits").size(17),
                row![
                    preset_card(
                        LimitPreset::Balanced,
                        "Balanced",
                        "8 req · 4 MB piece · 64 MB buf"
                    ),
                    preset_card(
                        LimitPreset::HighSpeed,
                        "High-Speed",
                        "32 req · 8 MB piece · 256 MB buf"
                    ),
                    preset_card(
                        LimitPreset::TenGig,
                        "10G / Max",
                        "64 req · 16 MB piece · 512 MB buf"
                    ),
                ]
                .spacing(10)
                .width(Fill),
                container(
                    column![
                        text("Fine-Grained Limits").size(15).color(TEXT_PRIMARY),
                        row![
                            self.limits
                                .input(LimitField::Requests, "Concurrent requests"),
                            self.limits
                                .input(LimitField::PerOrigin, "Requests per origin"),
                            self.limits.input(LimitField::Timeout, "Timeout (seconds)"),
                        ]
                        .spacing(12),
                        row![
                            self.limits
                                .input(LimitField::Buffers, "Range buffer (bytes)"),
                            self.limits.input(LimitField::Piece, "Piece size (bytes)"),
                            self.limits.input(
                                LimitField::Bandwidth,
                                "Download cap (bytes/s, blank for unlimited)"
                            ),
                        ]
                        .spacing(12),
                        button(if idle {
                            "Apply limits"
                        } else {
                            "Pause queue jobs to apply limits"
                        })
                        .style(primary_button)
                        .padding([8, 16])
                        .on_press_maybe((idle && !self.changing).then_some(Message::SaveLimits)),
                    ]
                    .spacing(12),
                )
                .padding(16)
                .width(Fill)
                .style(card_style),
                container(
                    column![
                        text("State Directory").size(14).color(TEXT_PRIMARY),
                        text(self.root.display().to_string())
                            .size(12)
                            .color(TEXT_MUTED),
                    ]
                    .spacing(4),
                )
                .padding(14)
                .width(Fill)
                .style(subcard_style),
            ]
            .spacing(14),
        )
        .height(Fill)
        .into()
    }
}

const BG_APP: Color = Color::from_rgb(0.051, 0.065, 0.091);
const BG_CARD: Color = Color::from_rgb(0.078, 0.098, 0.137);
const BG_SUBCARD: Color = Color::from_rgb(0.112, 0.145, 0.196);
const BORDER_SUBTLE: Color = Color::from_rgb(0.17, 0.215, 0.29);
const ACCENT: Color = Color::from_rgb(0.512, 0.862, 0.732);
const SUCCESS: Color = Color::from_rgb(0.204, 0.827, 0.600);
const WARNING: Color = Color::from_rgb(0.984, 0.749, 0.141);
const DANGER: Color = Color::from_rgb(0.973, 0.443, 0.443);
const TEXT_PRIMARY: Color = Color::from_rgb(0.945, 0.961, 0.976);
const TEXT_MUTED: Color = Color::from_rgb(0.616, 0.687, 0.79);

fn nav_button_style(active: bool) -> impl Fn(&Theme, button::Status) -> button::Style {
    move |_, status| {
        let hovered = matches!(status, button::Status::Hovered | button::Status::Pressed);
        let bg = if active {
            BG_SUBCARD
        } else if hovered {
            BG_CARD
        } else {
            Color::TRANSPARENT
        };
        button::Style {
            background: Some(Background::Color(bg)),
            text_color: if active { TEXT_PRIMARY } else { TEXT_MUTED },
            border: Border {
                color: if active {
                    BORDER_SUBTLE
                } else {
                    Color::TRANSPARENT
                },
                width: 1.0,
                radius: 8.0.into(),
            },
            ..Default::default()
        }
    }
}

fn app_background(_: &Theme) -> container::Style {
    container::Style {
        background: Some(Background::Color(BG_APP)),
        text_color: Some(TEXT_PRIMARY),
        ..Default::default()
    }
}

fn metric_card<'a>(
    label: &'a str,
    value: String,
    subtitle: String,
    accent: Color,
) -> Element<'a, Message> {
    container(
        column![
            text(label).size(11).color(TEXT_MUTED),
            text(value).size(20).color(accent),
            text(subtitle).size(12).color(TEXT_MUTED),
        ]
        .spacing(3),
    )
    .padding([10, 14])
    .width(Fill)
    .style(card_style)
    .into()
}

fn throughput_chart(history: &VecDeque<u64>, peak: u64, height: f32) -> Element<'static, Message> {
    let scale = peak.max(1);
    let mut bars = row![].spacing(3).height(Length::Fixed(height)).width(Fill);
    for _ in history.len()..HISTORY_SAMPLES {
        bars = bars.push(space().width(Fill));
    }
    for &sample in history {
        let ratio = ((sample as f64 / scale as f64) * 100.0).round() as u16;
        let filled = ratio.clamp(if sample > 0 { 6 } else { 2 }, 100);
        let empty = 100u16.saturating_sub(filled);
        let color = if sample == 0 {
            BORDER_SUBTLE
        } else if ratio >= 75 {
            SUCCESS
        } else {
            ACCENT
        };
        let mut bar_col = column![].width(Fill).height(Fill);
        if empty > 0 {
            bar_col = bar_col.push(space().height(Length::FillPortion(empty)));
        }
        bar_col = bar_col.push(
            container(space())
                .width(Fill)
                .height(Length::FillPortion(filled))
                .style(move |_| container::Style {
                    background: Some(Background::Color(color)),
                    border: Border {
                        radius: 2.0.into(),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
        );
        bars = bars.push(bar_col);
    }
    if height <= 32. {
        return bars.into();
    }
    container(
        column![
            row![
                text("THROUGHPUT HISTORY")
                    .size(11)
                    .color(TEXT_MUTED)
                    .width(Fill),
                text(if peak > 0 {
                    format!("scale: {}/s", human(peak))
                } else {
                    "waiting for traffic".to_owned()
                })
                .size(11)
                .color(TEXT_MUTED),
            ]
            .align_y(iced::Center),
            bars,
        ]
        .spacing(6),
    )
    .padding([10, 14])
    .width(Fill)
    .style(card_style)
    .into()
}

fn card_style(_: &Theme) -> container::Style {
    container::Style {
        background: Some(Background::Color(BG_CARD)),
        text_color: Some(TEXT_PRIMARY),
        border: Border {
            color: BORDER_SUBTLE,
            width: 1.0,
            radius: 10.0.into(),
        },
        ..Default::default()
    }
}

fn subcard_style(_: &Theme) -> container::Style {
    container::Style {
        background: Some(Background::Color(BG_SUBCARD)),
        text_color: Some(TEXT_PRIMARY),
        border: Border {
            color: BORDER_SUBTLE,
            width: 1.0,
            radius: 7.0.into(),
        },
        ..Default::default()
    }
}

fn pill(label: impl Into<String>, accent: Color) -> Element<'static, Message> {
    let bg = Color { a: 0.14, ..accent };
    let border = Color { a: 0.45, ..accent };
    container(text(label.into()).size(11).color(accent))
        .padding([3, 8])
        .style(move |_| container::Style {
            background: Some(Background::Color(bg)),
            border: Border {
                color: border,
                width: 1.0,
                radius: 999.0.into(),
            },
            ..Default::default()
        })
        .into()
}

fn bar_style(accent: Color) -> impl Fn(&Theme) -> progress_bar::Style {
    move |_| progress_bar::Style {
        background: Background::Color(BG_SUBCARD),
        bar: Background::Color(accent),
        border: Border {
            color: BORDER_SUBTLE,
            width: 0.5,
            radius: 999.0.into(),
        },
    }
}

fn primary_button(_: &Theme, status: button::Status) -> button::Style {
    let bg = match status {
        button::Status::Hovered => Color::from_rgb(0.62, 0.92, 0.80),
        button::Status::Pressed => Color::from_rgb(0.42, 0.75, 0.63),
        button::Status::Disabled => BG_SUBCARD,
        button::Status::Active => ACCENT,
    };
    button::Style {
        background: Some(Background::Color(bg)),
        text_color: if status == button::Status::Disabled {
            TEXT_MUTED
        } else {
            BG_APP
        },
        border: Border {
            radius: 7.0.into(),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn ghost_button(_: &Theme, status: button::Status) -> button::Style {
    let bg = match status {
        button::Status::Hovered => BG_SUBCARD,
        button::Status::Pressed => BORDER_SUBTLE,
        _ => BG_CARD,
    };
    button::Style {
        background: Some(Background::Color(bg)),
        text_color: TEXT_PRIMARY,
        border: Border {
            color: BORDER_SUBTLE,
            width: 1.0,
            radius: 7.0.into(),
        },
        ..Default::default()
    }
}

fn danger_button(_: &Theme, status: button::Status) -> button::Style {
    let bg = match status {
        button::Status::Hovered => Color { a: 0.24, ..DANGER },
        _ => Color { a: 0.12, ..DANGER },
    };
    button::Style {
        background: Some(Background::Color(bg)),
        text_color: DANGER,
        border: Border {
            color: Color { a: 0.45, ..DANGER },
            width: 1.0,
            radius: 7.0.into(),
        },
        ..Default::default()
    }
}

fn human(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1000.0 && unit + 1 < UNITS.len() {
        value /= 1000.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

fn eta(seconds: u64) -> String {
    match seconds {
        0..60 => format!("{seconds}s"),
        60..3600 => format!("{}m", seconds / 60),
        _ => format!("{}h{:02}m", seconds / 3600, seconds % 3600 / 60),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_row_shows_peer_origin_and_offers_upload_revocation() {
        let row = Row {
            id: 19,
            batch: None,
            length: None,
            destination: PathBuf::from("artifact"),
            status: Status::Running,
            detail: None,
            progress: Some(synkrisis::Progress {
                piece_map: None,
                phase: Phase::Seeding,
                bytes: 8,
                reused_bytes: 0,
                total: Some(8),
                peer_bytes: 8,
                uploaded_bytes: 3,
                peer_listener: Some("127.0.0.1:8080".parse().unwrap()),
                sources: vec![synkrisis::SourceProgress {
                    origin: "http://127.0.0.1:8081".to_owned(),
                    peer: true,
                    bytes: 8,
                }],
            }),
            needs_source: false,
            sharing_enabled: true,
        };
        let mut simulator = iced_test::simulator(inspector::file_actions(&row));
        assert!(simulator.find("Seeding").is_ok());
        assert!(
            simulator
                .find("Peer http://127.0.0.1:8081 · 8 bytes")
                .is_ok()
        );
        simulator.click("Stop sharing").unwrap();
        assert!(
            simulator
                .into_messages()
                .into_iter()
                .any(|message| matches!(message, Message::StopSharing(19)))
        );
    }

    #[test]
    fn a_running_cli_batch_shows_rate_progress_and_its_active_files() {
        let job = |name: &str, state, bytes, rate| runs::RunJob {
            uploaded_bytes: 0,
            sources: vec![],
            piece_map: None,
            destination: PathBuf::from("/data/models/x").join(name),
            state,
            bytes,
            reused_bytes: 0,
            total: Some(2_000_000_000),
            bytes_per_second: rate,
            verified: None,
            error: None,
        };
        let listed = runs::Listed {
            run: runs::Run {
                version: 1,
                pid: std::process::id(),
                name: "qwen".to_owned(),
                started: 0,
                updated: 0,
                finished: false,
                jobs: vec![
                    job("a.gguf", runs::State::Done, 2_000_000_000, 0),
                    job("b.gguf", runs::State::Transferring, 500_000_000, 40_000_000),
                ],
            },
            interrupted: false,
        };
        inspector::check_run(&listed);
    }
}
