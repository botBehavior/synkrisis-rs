#![cfg_attr(all(target_os = "windows", not(test)), windows_subsystem = "windows")]

use std::{
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use clap::Parser;
use iced::{
    Element, Fill, Subscription, Task, Theme,
    widget::{
        button, checkbox, column, container, progress_bar, row, scrollable, text, text_input,
    },
};
use synkrisis::{
    Job, Options, Phase,
    control::{self, DesktopClient, Operation},
    manifest,
    queue::{Queue, Row, Snapshot, Status},
};

#[derive(Parser)]
#[command(version, about = "Synkrisis desktop download queue")]
struct Arguments {
    /// Store the private queue in an explicit directory.
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(long, hide = true)]
    serve: bool,
}

#[derive(Default, Clone)]
struct Form {
    urls: String,
    destination: String,
    digest: String,
    peer_profile: String,
    batch: bool,
    metalink: bool,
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

struct Desktop {
    client: Arc<DesktopClient>,
    polling: bool,
    changing: bool,
    snapshot: Snapshot,
    form: Form,
    limits: Option<LimitForm>,
    error: Option<String>,
}

#[derive(Debug, Clone)]
enum Message {
    Tick,
    Urls(String),
    Destination(String),
    Digest(String),
    PeerProfile(String),
    Batch(bool),
    Metalink(bool),
    Add,
    Pause(u64),
    Resume(u64),
    Remove(u64),
    StopSharing(u64),
    Background(bool),
    ToggleLimits,
    EditLimit(LimitField, String),
    SaveLimits,
    CliAccess(bool),
    Polled(Result<Snapshot, String>),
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

    let (client, snapshot) = runtime.block_on(open_desktop(root))?;
    let client = Arc::new(client);
    iced::application(
        move || Desktop {
            snapshot: snapshot.clone(),
            client: Arc::clone(&client),
            polling: false,
            changing: false,
            form: Form::default(),
            limits: None,
            error: None,
        },
        Desktop::update,
        Desktop::view,
    )
    .title("Synkrisis")
    .theme(Theme::Dark)
    .window_size((940.0, 640.0))
    .subscription(Desktop::subscription)
    .run()
    .map_err(|error| anyhow::anyhow!("desktop window: {error}"))
}

async fn open_desktop(root: PathBuf) -> Result<(DesktopClient, Snapshot)> {
    if let Ok(client) = DesktopClient::attach(root.clone()).await {
        let status = client.call(Operation::Status).await?;
        return Ok((client, status));
    }

    let mut child = start_service(&root)?;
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

fn start_service(root: &Path) -> Result<Child> {
    let mut command = Command::new(std::env::current_exe()?);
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
        iced::time::every(Duration::from_millis(200)).map(|_| Message::Tick)
    }

    fn update(&mut self, message: Message) -> Task<Message> {
        let task = match message {
            Message::Tick if !self.polling && !self.changing => {
                self.polling = true;
                let client = Arc::clone(&self.client);
                return Task::perform(
                    async move {
                        client
                            .call(Operation::Status)
                            .await
                            .map_err(|error| format!("{error:#}"))
                    },
                    Message::Polled,
                );
            }
            Message::Tick => return Task::none(),
            Message::Polled(result) => {
                self.polling = false;
                if !self.changing {
                    match result {
                        Ok(snapshot) => self.snapshot = snapshot,
                        Err(error) => self.error = Some(error),
                    }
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
                            self.form.urls.clear();
                            self.form.destination.clear();
                            self.form.digest.clear();
                            self.form.peer_profile.clear();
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
            Message::Add => self.add().map(|op| (op, true)),
            Message::Pause(id) => Ok((Operation::Pause { id }, false)),
            Message::Resume(id) => self.resume(id).map(|op| (op, false)),
            Message::StopSharing(id) => Ok((Operation::StopSharing { id }, false)),
            Message::Remove(id) => Ok((Operation::Remove { id }, false)),
            Message::ToggleLimits => {
                self.limits = if self.limits.is_some() {
                    None
                } else {
                    Some(self.snapshot.settings.limits.unwrap_or_default().into())
                };
                return Task::none();
            }
            Message::EditLimit(field, value) => {
                if let Some(form) = &mut self.limits {
                    form.set(field, value);
                }
                return Task::none();
            }
            Message::SaveLimits => self
                .limits
                .as_ref()
                .context("transfer limits form")
                .and_then(LimitForm::read)
                .map(|limits| (Operation::SetLimits { limits }, false)),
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
        let jobs = if self.form.batch {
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
            jobs
        } else {
            let sources = self
                .form
                .urls
                .split_whitespace()
                .map(str::parse)
                .collect::<Result<_, _>>()?;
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
            vec![job]
        };
        Ok(Operation::Add {
            jobs: jobs.into_iter().map(Into::into).collect(),
        })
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
        let title = row![
            text("Synkrisis").size(30).width(Fill),
            checkbox(self.snapshot.settings.background)
                .label("Continue after closing")
                .on_toggle(Message::Background),
            checkbox(self.snapshot.settings.cli_access)
                .label("Allow CLI control")
                .on_toggle(Message::CliAccess),
            button(if self.limits.is_some() {
                "Hide limits"
            } else {
                "Transfer limits"
            })
            .on_press(Message::ToggleLimits),
        ]
        .spacing(16)
        .align_y(iced::Center);
        let add_form = if self.form.batch {
            column![
                row![
                    text_input("Manifest file path", &self.form.urls).on_input(Message::Urls),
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
                text_input("Source URLs separated by spaces", &self.form.urls)
                    .on_input(Message::Urls),
                text_input("Destination file path", &self.form.destination)
                    .on_input(Message::Destination),
                text_input("SHA-256 digest (optional)", &self.form.digest)
                    .on_input(Message::Digest),
                text_input("Peer profile JSON path (optional)", &self.form.peer_profile)
                    .on_input(Message::PeerProfile),
            ]
            .spacing(8)
        };

        let add = container(
            column![
                row![
                    text(if self.form.batch {
                        "Import batch"
                    } else {
                        "Add transfer"
                    })
                    .size(18)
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
                .on_press(Message::Add),
            ]
            .spacing(10),
        )
        .padding(16)
        .width(Fill)
        .style(container::rounded_box);

        let jobs = self
            .snapshot
            .jobs
            .iter()
            .fold(column![].spacing(8).width(Fill), |list, entry| {
                list.push(job_row(entry))
            });
        let mut content = column![title].spacing(14);
        if let Some(limits) = &self.limits {
            let idle = self.snapshot.jobs.iter().all(|job| {
                !matches!(
                    job.status,
                    Status::Running | Status::Pausing | Status::Queued
                )
            });
            content = content.push(
                container(
                    column![
                        row![
                            limits.input(LimitField::Requests, "Concurrent requests"),
                            limits.input(LimitField::PerOrigin, "Requests per origin"),
                            limits.input(LimitField::Timeout, "Timeout (seconds)"),
                        ]
                        .spacing(10),
                        row![
                            limits.input(LimitField::Buffers, "Range buffer (bytes)"),
                            limits.input(LimitField::Piece, "Piece size (bytes)"),
                            limits.input(
                                LimitField::Bandwidth,
                                "Download cap (bytes/s, blank for unlimited)"
                            ),
                        ]
                        .spacing(10),
                        button(if idle {
                            "Apply limits"
                        } else {
                            "Pause jobs to apply limits"
                        })
                        .on_press_maybe((idle && !self.changing).then_some(Message::SaveLimits)),
                    ]
                    .spacing(8),
                )
                .padding(12)
                .style(container::rounded_box),
            );
        }
        content = content.push(add).push(text("Queue").size(19));
        if let Some(error) = self.error.as_deref().or(self.snapshot.notice.as_deref()) {
            content = content.push(text(error).style(text::danger));
        }
        if self.snapshot.jobs.is_empty() {
            content = content.push(text("No transfers"));
        } else {
            content = content.push(scrollable(jobs).height(Fill));
        }

        container(content)
            .padding(20)
            .width(Fill)
            .height(Fill)
            .into()
    }
}

fn job_row(entry: &Row) -> Element<'_, Message> {
    let label = match entry.status {
        Status::Queued => "Queued",
        Status::Running => match entry.progress.as_ref().map(|progress| progress.phase) {
            Some(Phase::Probing) | None => "Connecting",
            Some(Phase::Transferring) => "Downloading",
            Some(Phase::Verifying) => "Verifying",
            Some(Phase::Seeding) => "Seeding",
        },
        Status::Pausing => "Saving progress",
        Status::Paused => "Paused",
        Status::Completed => "Completed",
        Status::Failed => "Failed",
    };
    let details = if entry.needs_source && matches!(entry.status, Status::Paused | Status::Failed) {
        "Enter a fresh URL above to resume".to_owned()
    } else {
        entry.detail.clone().unwrap_or_default()
    };
    let mut identity = column![
        text(entry.destination.display().to_string()).size(15),
        text(label).size(13)
    ]
    .spacing(3)
    .width(Fill);
    if !details.is_empty() {
        identity = identity.push(text(details).size(13));
    }
    if let Some(progress) = &entry.progress {
        let bytes = match progress.total {
            Some(total) => format!("{} / {} bytes", progress.bytes, total),
            None => format!("{} bytes", progress.bytes),
        };
        identity = identity.push(text(bytes).size(12));
        if progress.peer_bytes > 0
            || progress.uploaded_bytes > 0
            || progress.peer_listener.is_some()
        {
            identity = identity.push(
                text(format!(
                    "From peers: {} bytes · Uploaded: {} bytes",
                    progress.peer_bytes, progress.uploaded_bytes
                ))
                .size(12),
            );
        }
        if let Some(address) = progress.peer_listener {
            identity = identity.push(text(format!("Peer listener: {address}")).size(12));
        }
        for source in &progress.sources {
            let kind = if source.peer { "Peer" } else { "Origin" };
            identity = identity
                .push(text(format!("{kind} {} · {} bytes", source.origin, source.bytes)).size(12));
        }
        if let Some(total) = progress.total.filter(|total| *total > 0) {
            identity = identity.push(progress_bar(
                0.0..=1.0,
                (progress.bytes as f64 / total as f64).min(1.0) as f32,
            ));
        }
    }

    let mut row = row![identity].spacing(8).align_y(iced::Center);
    if matches!(entry.status, Status::Queued | Status::Running) {
        row = row.push(button("Pause").on_press(Message::Pause(entry.id)));
    }
    if entry.status == Status::Running && entry.sharing_enabled {
        row = row.push(button("Stop sharing").on_press(Message::StopSharing(entry.id)));
    }
    if matches!(entry.status, Status::Paused | Status::Failed) {
        row = row.push(button("Resume").on_press(Message::Resume(entry.id)));
    }
    if !matches!(entry.status, Status::Pausing | Status::Running) {
        row = row.push(button("Remove from queue").on_press(Message::Remove(entry.id)));
    }
    container(row)
        .width(Fill)
        .padding(12)
        .style(container::rounded_box)
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_row_shows_peer_origin_and_offers_upload_revocation() {
        let row = Row {
            id: 19,
            destination: PathBuf::from("artifact"),
            status: Status::Running,
            detail: None,
            progress: Some(synkrisis::Progress {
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
        let mut simulator = iced_test::simulator(job_row(&row));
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
}
