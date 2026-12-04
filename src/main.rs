use std::{
    path::{Path, PathBuf},
    process::ExitCode,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use clap::{Args, Parser, Subcommand};
use futures_util::{StreamExt, stream};
use reqwest::Url;
use synkrisis::{
    CancellationToken, Engine, Job, Options, Progress, Receipt,
    control::{self, Operation},
    manifest, runs,
};
use tokio::io::AsyncReadExt;

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    /// Profile directory for live status and the desktop queue.
    #[arg(long, global = true, env = "SYNKRISIS_STATE_DIR")]
    state_dir: Option<PathBuf>,
    /// With no command: what is transferring now and what finished recently.
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Args)]
struct TransferOptions {
    #[arg(long, default_value_t = 4)]
    requests: usize,
    #[arg(long, default_value_t = 4)]
    requests_per_origin: usize,
    #[arg(long, default_value_t = 32 * 1024 * 1024)]
    buffer_bytes: usize,
    #[arg(long, default_value_t = 4 * 1024 * 1024)]
    piece_bytes: usize,
    #[arg(long, default_value_t = 30)]
    timeout_seconds: u64,
    #[arg(long, value_name = "BYTES_PER_SECOND")]
    bandwidth: Option<u64>,
    #[arg(long, value_name = "HTTPS_ORIGIN=ENV_NAME")]
    auth_env: Vec<String>,
    #[arg(long)]
    json: bool,
    #[arg(long, requires = "json")]
    progress: bool,
}

impl TransferOptions {
    fn engine(&self) -> Result<Engine> {
        ensure!(self.timeout_seconds > 0, "timeout must be positive");
        let mut network = synkrisis::Network::from_environment()?;
        for scope in &self.auth_env {
            network = network.with_bearer_env(scope)?;
        }
        Engine::with_network(
            Options {
                requests: self.requests,
                requests_per_origin: self.requests_per_origin,
                buffer_bytes: self.buffer_bytes,
                piece_bytes: self.piece_bytes,
                timeout: Duration::from_secs(self.timeout_seconds),
                bandwidth_bytes_per_second: self.bandwidth,
            },
            network,
        )
    }
}

#[derive(Subcommand)]
enum Command {
    /// Fetch an artifact to an explicit destination.
    Fetch {
        url: Option<Url>,
        #[arg(short, long)]
        output: PathBuf,
        #[arg(long = "mirror")]
        mirrors: Vec<Url>,
        #[arg(long)]
        sha256: Option<String>,
        #[arg(long)]
        length: Option<u64>,
        #[arg(long)]
        peer_profile: Option<PathBuf>,
        #[command(flatten)]
        transfer: TransferOptions,
    },
    /// Fetch artifacts described by a batch manifest.
    Batch {
        input: PathBuf,
        #[arg(short, long)]
        output_dir: PathBuf,
        #[arg(long, value_enum, default_value = "json")]
        format: manifest::Format,
        #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u16).range(1..=128))]
        jobs: u16,
        #[command(flatten)]
        transfer: TransferOptions,
    },
    /// What is transferring now and what finished recently (same as no command).
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Inspect or control a running desktop queue, if enabled in its settings.
    Desktop {
        #[command(subcommand)]
        action: DesktopAction,
    },
}

#[derive(Subcommand)]
enum DesktopAction {
    Status,
    Pause {
        id: u64,
    },
    Resume {
        id: u64,
        #[arg(long)]
        source: Option<String>,
    },
    StopSharing {
        id: u64,
    },
    Remove {
        id: u64,
    },
    Add {
        url: Url,
        #[arg(short, long)]
        output: PathBuf,
        #[arg(long = "mirror")]
        mirrors: Vec<Url>,
        #[arg(long)]
        sha256: Option<String>,
    },
}

impl From<DesktopAction> for Operation {
    fn from(action: DesktopAction) -> Self {
        match action {
            DesktopAction::Status => Self::Status,
            DesktopAction::Pause { id } => Self::Pause { id },
            DesktopAction::Resume { id, source } => Self::Resume { id, source },
            DesktopAction::Remove { id } => Self::Remove { id },
            DesktopAction::StopSharing { id } => Self::StopSharing { id },
            DesktopAction::Add {
                url,
                output,
                mirrors,
                sha256,
            } => Self::Add {
                jobs: vec![
                    Job {
                        sources: std::iter::once(url).chain(mirrors).collect(),
                        destination: output,
                        length: None,
                        sha256,
                        pieces: None,
                        peer: Default::default(),
                    }
                    .into(),
                ],
            },
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let stop = CancellationToken::new();
    let work = run(cli, &stop);
    tokio::pin!(work);
    let result = tokio::select! {
        result = &mut work => result,
        signal = tokio::signal::ctrl_c() => {
            if let Err(error) = signal {
                eprintln!("synkrisis: could not listen for interruption: {error}");
                return ExitCode::FAILURE;
            }
            stop.cancel();
            let _ = work.await;
            eprintln!("synkrisis: interrupted");
            return ExitCode::from(130);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("synkrisis: {error:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli, stop: &CancellationToken) -> Result<()> {
    let state = match cli.state_dir {
        Some(root) => root,
        None => control::default_state_dir()?,
    };
    match cli.command.unwrap_or(Command::Status { json: false }) {
        Command::Status { json } => status(&state, json)?,
        Command::Desktop { action } => {
            let root = state;
            // A relative CLI destination belongs to the invoking directory,
            // even when the desktop worker was launched elsewhere.
            let mut operation = Operation::from(action);
            if let Operation::Add { jobs } = &mut operation {
                let cwd = std::env::current_dir()?;
                for job in jobs {
                    if job.destination.is_relative() {
                        job.destination = cwd.join(&job.destination);
                    }
                }
            }
            let snapshot = control::cli_call(&root, operation).await?;
            println!("{}", serde_json::to_string(&snapshot)?);
        }
        Command::Fetch {
            url,
            output,
            mirrors,
            sha256,
            length,
            peer_profile,
            transfer,
        } => {
            let engine = transfer.engine()?;
            if let Some(parent) = output.parent().filter(|path| !path.as_os_str().is_empty()) {
                tokio::fs::create_dir_all(parent)
                    .await
                    .with_context(|| format!("create {}", parent.display()))?;
            }
            let mut job = Job {
                sources: url.into_iter().chain(mirrors).collect(),
                destination: output,
                length,
                sha256,
                pieces: None,
                peer: Default::default(),
            };
            if let Some(path) = peer_profile {
                synkrisis::peer::Profile::read(&path)?.apply(&mut job)?;
            }
            let name = job.destination.file_name().map_or_else(
                || "fetch".into(),
                |name| name.to_string_lossy().into_owned(),
            );
            let recorder = recorder(&state, name, std::slice::from_ref(&job));
            let printer = progress_printer(transfer.progress, 1, recorder.as_ref());
            let result = engine
                .fetch_with(job, stop, transfer.requests, &printer)
                .await;
            if let Some(recorder) = &recorder {
                recorder.finished(0, &result);
            }
            report(&result?, transfer.json)?;
        }
        Command::Batch {
            input,
            output_dir,
            format,
            jobs: max_jobs,
            transfer,
        } => {
            let engine = transfer.engine()?;
            let maximum = 16 * 1024 * 1024;
            let mut content = String::new();
            tokio::fs::File::open(&input)
                .await?
                .take(maximum + 1)
                .read_to_string(&mut content)
                .await?;
            ensure!(content.len() as u64 <= maximum, "manifest exceeds 16 MiB");
            tokio::fs::create_dir_all(&output_dir)
                .await
                .with_context(|| format!("create {}", output_dir.display()))?;
            let root = tokio::fs::canonicalize(output_dir)
                .await
                .context("batch output directory")?;
            let jobs = manifest::parse(&content, &root, format)?;
            let name = input.file_name().map_or_else(
                || "batch".into(),
                |name| name.to_string_lossy().into_owned(),
            );
            let recorder = recorder(&state, name, &jobs);
            let recorder = recorder.as_ref();
            let mut failed = 0;
            let jobs_at_once = usize::from(max_jobs).min(jobs.len()).min(transfer.requests);
            let pieces_at_once = transfer.requests.div_ceil(jobs_at_once);
            let engine = &engine;
            let root = &root;
            let mut running = stream::iter(jobs.into_iter().enumerate())
                .map(|(index, job)| async move {
                    let result = async {
                        if stop.is_cancelled() {
                            return Err(synkrisis::Cancelled.into());
                        }
                        manifest::prepare_parent(root, &job.destination)?;
                        let printer = progress_printer(transfer.progress, index + 1, recorder);
                        engine.fetch_with(job, stop, pieces_at_once, &printer).await
                    }
                    .await;
                    (index, result)
                })
                .buffer_unordered(jobs_at_once);
            while let Some((index, result)) = running.next().await {
                if let Some(recorder) = recorder {
                    recorder.finished(index, &result);
                }
                match result {
                    Ok(receipt) if transfer.json => println!(
                        "{}",
                        serde_json::json!({
                            "version": 1, "event": "completed", "job": index + 1, "receipt": receipt
                        })
                    ),
                    Ok(receipt) => report(&receipt, false)?,
                    Err(error) if error.is::<synkrisis::Cancelled>() => {}
                    Err(error) => {
                        failed += 1;
                        if transfer.json {
                            println!(
                                "{}",
                                serde_json::json!({
                                    "version": 1, "event": "failed", "job": index + 1,
                                    "error": format!("{error:#}"),
                                })
                            );
                        } else {
                            eprintln!("Job {} failed: {error:#}", index + 1);
                        }
                    }
                }
            }
            ensure!(failed == 0, "{failed} batch jobs failed");
        }
    }
    Ok(())
}

fn recorder(state: &Path, name: String, jobs: &[Job]) -> Option<runs::Recorder> {
    runs::Recorder::start(state, name, jobs)
        .inspect_err(|error| eprintln!("synkrisis: live status unavailable: {error:#}"))
        .ok()
}

fn progress_printer(
    enabled: bool,
    job: usize,
    recorder: Option<&runs::Recorder>,
) -> impl Fn(Progress) + Send + Sync {
    let announced = AtomicBool::new(false);
    move |progress| {
        if let Some(recorder) = recorder {
            recorder.progress(job - 1, &progress);
        }
        if let Some(address) = progress.peer_listener
            && !announced.swap(true, Ordering::Relaxed)
        {
            eprintln!("Job {job} peer listener: {address}");
        }
        if enabled {
            println!(
                "{}",
                serde_json::json!({
                    "version": 1, "event": "progress", "job": job, "progress": progress,
                })
            );
        }
    }
}

fn report(receipt: &Receipt, json: bool) -> Result<()> {
    if json {
        let mut value = serde_json::to_value(receipt)?;
        value["version"] = serde_json::json!(1);
        value["event"] = serde_json::json!("completed");
        println!("{value}");
    } else {
        let verification = if receipt.sha256_verified {
            "artifact SHA-256 verified"
        } else if receipt.piece_hashes_verified {
            "piece SHA-256 hashes verified"
        } else {
            "transport checks"
        };
        println!(
            "Completed {} bytes, {} reused ({verification})",
            receipt.bytes, receipt.reused_bytes
        );
        if receipt.peer_bytes > 0 || receipt.uploaded_bytes > 0 {
            println!(
                "Peer bytes received: {}  |  Uploaded: {}",
                receipt.peer_bytes, receipt.uploaded_bytes
            );
        }
    }
    Ok(())
}

fn status(state: &Path, json: bool) -> Result<()> {
    let runs = runs::list(state)?;
    if json {
        let value: Vec<_> = runs
            .iter()
            .map(|listed| {
                let mut value = serde_json::to_value(&listed.run).unwrap_or_default();
                value["interrupted"] = listed.interrupted.into();
                value
            })
            .collect();
        println!("{}", serde_json::to_string(&value)?);
        return Ok(());
    }
    if runs.is_empty() {
        println!("Nothing transferring, and nothing finished in the last day.");
        return Ok(());
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    for listed in &runs {
        let run = &listed.run;
        let failed = run
            .jobs
            .iter()
            .filter(|job| job.state == runs::State::Failed)
            .count();
        let done = run
            .jobs
            .iter()
            .filter(|job| job.state == runs::State::Done)
            .count();
        let (mark, state) = if listed.interrupted {
            ("!", "interrupted".to_owned())
        } else if !run.finished {
            ("~", "running".to_owned())
        } else if failed > 0 {
            ("x", format!("{failed} failed"))
        } else if done == run.jobs.len() {
            ("+", "done".to_owned())
        } else {
            ("-", "stopped".to_owned())
        };
        let files = if run.jobs.len() == 1 {
            String::new()
        } else {
            format!(" ({done}/{} files)", run.jobs.len())
        };
        let amount = match run.total() {
            Some(total) if total > 0 => format!(
                "{} / {}  {:>3}%",
                human(run.bytes()),
                human(total),
                run.bytes() * 100 / total
            ),
            _ => human(run.bytes()),
        };
        let mut line = format!("{mark} {}{files}  {amount}  {state}", run.name);
        if !run.finished && !listed.interrupted {
            let rate = run.bytes_per_second();
            line += &format!("  {}/s", human(rate));
            if let Some(total) = run.total()
                && rate > 0
            {
                line += &format!(
                    "  eta {}",
                    duration(total.saturating_sub(run.bytes()) / rate)
                );
            }
        } else {
            line += &format!("  {} ago", duration(now.saturating_sub(run.updated)));
        }
        println!("{line}");
        for job in run
            .jobs
            .iter()
            .filter(|job| job.state == runs::State::Failed)
        {
            println!(
                "    {}: {}",
                job.destination.display(),
                job.error.as_deref().unwrap_or("failed")
            );
        }
    }
    Ok(())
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

fn duration(seconds: u64) -> String {
    match seconds {
        0..60 => format!("{seconds}s"),
        60..3600 => format!("{}m", seconds / 60),
        3600..86_400 => format!("{}h{:02}m", seconds / 3600, seconds % 3600 / 60),
        _ => format!("{}d", seconds / 86_400),
    }
}
