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
    hub, manifest, runs,
};
use tokio::io::AsyncReadExt;

#[derive(Parser)]
#[command(
    version,
    about,
    args_conflicts_with_subcommands = true,
    override_usage = "synkrisis [WHAT] [WHERE] [PATTERN...]\n       synkrisis <COMMAND>",
    after_help = "WHAT is a Hugging Face repo (org/repo, org/repo@rev, hf:datasets/org/set) or any\n\
huggingface.co link (repo page, /tree/, /blob/, /resolve/), a plain http(s) URL, or a\n\
.json / .meta4 batch manifest. Arguments with * or ? are file patterns for repo pulls.\n\
A repo lands in ./<repo>, a file in ./<file name>, unless WHERE says otherwise.\
magnet: links and .torrent files run through the torrent engine, staged under the\n\
state directory and delivered through the safe-file gate.\n\
With nothing at all, shows what is transferring now and what finished recently."
)]
struct Cli {
    /// Profile directory for live status and the desktop queue.
    #[arg(long, global = true, env = "SYNKRISIS_STATE_DIR")]
    state_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Command>,
    #[command(flatten)]
    simple: Simple,
}

#[derive(Args)]
struct Simple {
    /// Repo, URL or manifest to fetch.
    #[arg(value_name = "WHAT")]
    what: Option<String>,
    /// Destination, then optional file patterns (any argument with * or ?).
    #[arg(value_name = "WHERE")]
    rest: Vec<String>,
    /// Only files matching this pattern (repeatable; same as a bare pattern argument).
    #[arg(short, long, value_name = "PATTERN")]
    include: Vec<String>,
    /// Resolve and list what would be fetched, then stop.
    #[arg(long)]
    dry_run: bool,
    /// Files fetched at once.
    #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u16).range(1..=128))]
    jobs: u16,
    #[command(flatten)]
    transfer: TransferOptions,
}

#[derive(Args)]
struct TransferOptions {
    /// Concurrent range requests [default: 4; 16 for the short form].
    #[arg(long)]
    requests: Option<usize>,
    /// Concurrent requests per origin [default: 4; 16 for the short form].
    #[arg(long)]
    requests_per_origin: Option<usize>,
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
    /// A bearer token in hand for one origin (the hub token for hub pulls).
    #[arg(skip)]
    bearer: Option<(String, String)>,
}

impl TransferOptions {
    fn defaults(mut self, requests: usize) -> Self {
        self.requests.get_or_insert(requests);
        self.requests_per_origin.get_or_insert(requests);
        self
    }

    fn requests(&self) -> usize {
        self.requests.unwrap_or(4)
    }

    fn engine(&self) -> Result<Engine> {
        ensure!(self.timeout_seconds > 0, "timeout must be positive");
        let mut network = synkrisis::Network::from_environment()?;
        for scope in &self.auth_env {
            network = network.with_bearer_env(scope)?;
        }
        if let Some((origin, token)) = &self.bearer {
            network = network.with_bearer_token(origin, token.clone())?;
        }
        Engine::with_network(
            Options {
                requests: self.requests(),
                requests_per_origin: self.requests_per_origin.unwrap_or(4),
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
    let Some(command) = cli.command else {
        return match cli.simple.what.clone() {
            Some(what) => simple(cli.simple, what, &state, stop).await,
            None => status(&state, false),
        };
    };
    match command {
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
            if let Some(url) = url.as_ref().filter(|url| synkrisis::torrent::source_url(url).is_some())
            {
                let what = synkrisis::torrent::source_url(url).unwrap_or_default();
                ensure!(mirrors.is_empty(), "mirrors only apply to http fetches");
                ensure!(
                    sha256.is_none() && length.is_none() && peer_profile.is_none(),
                    "the torrent engine ignores --sha256, --length and --peer-profile"
                );
                if let Some(parent) = output.parent().filter(|path| !path.as_os_str().is_empty()) {
                    tokio::fs::create_dir_all(parent)
                        .await
                        .with_context(|| format!("create {}", parent.display()))?;
                }
                let name = output.file_name().map_or_else(
                    || "torrent".into(),
                    |name| name.to_string_lossy().into_owned(),
                );
                torrent_live(&what, output, &state, &transfer, name, stop).await?;
                return Ok(());
            }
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
                .fetch_with(job, stop, transfer.requests(), &printer)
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
            let (root, jobs) = load_manifest(&input, &output_dir, format).await?;
            let name = input.file_name().map_or_else(
                || "batch".into(),
                |name| name.to_string_lossy().into_owned(),
            );
            let recorder = recorder(&state, name, &jobs);
            run_jobs(
                &engine,
                jobs,
                &root,
                usize::from(max_jobs),
                &transfer,
                recorder.as_ref(),
                stop,
                true,
            )
            .await?;
        }
    }
    Ok(())
}

async fn load_manifest(
    input: &Path,
    output_dir: &Path,
    format: manifest::Format,
) -> Result<(PathBuf, Vec<Job>)> {
    let maximum = 16 * 1024 * 1024;
    let mut content = String::new();
    tokio::fs::File::open(input)
        .await
        .with_context(|| format!("open {}", input.display()))?
        .take(maximum + 1)
        .read_to_string(&mut content)
        .await?;
    ensure!(content.len() as u64 <= maximum, "manifest exceeds 16 MiB");
    let root = output_root(output_dir).await?;
    let jobs = manifest::parse(&content, &root, format)?;
    Ok((root, jobs))
}

async fn output_root(directory: &Path) -> Result<PathBuf> {
    tokio::fs::create_dir_all(directory)
        .await
        .with_context(|| format!("create {}", directory.display()))?;
    tokio::fs::canonicalize(directory)
        .await
        .with_context(|| format!("resolve {}", directory.display()))
}

/// `synkrisis WHAT [WHERE] [PATTERN...]`: work out what WHAT names, fetch it with
/// sensible defaults, and draw one live line while it runs.
async fn simple(
    arguments: Simple,
    what: String,
    state: &Path,
    stop: &CancellationToken,
) -> Result<()> {
    let Simple {
        rest,
        mut include,
        dry_run,
        jobs: max_jobs,
        transfer,
        ..
    } = arguments;
    let transfer = transfer.defaults(16);
    let mut destination: Option<PathBuf> = None;
    for argument in rest {
        if hub::is_pattern(&argument) {
            include.push(argument);
        } else if destination.is_none() {
            destination = Some(argument.into());
        } else {
            anyhow::bail!(
                "unexpected argument {argument:?}: give one destination, then patterns containing * or ?"
            );
        }
    }
    let into_directory =
        |path: &Path| path.is_dir() || path.as_os_str().to_string_lossy().ends_with('/');

    // Magnets and .torrent files run through the torrent engine.
    if synkrisis::torrent::is_torrent(&what) {
        ensure!(include.is_empty(), "patterns only apply to repo pulls");
        return torrent_simple(&what, destination, into_directory, transfer, state, dry_run, stop)
            .await;
    }

    // A manifest on disk runs as a batch.
    let local = Path::new(&what);
    if local.is_file() {
        ensure!(include.is_empty(), "patterns only apply to repo pulls");
        let format = match local.extension().and_then(|extension| extension.to_str()) {
            Some("meta4" | "metalink") => manifest::Format::Metalink,
            _ => manifest::Format::Json,
        };
        let (root, jobs) = load_manifest(
            local,
            destination.as_deref().unwrap_or(Path::new(".")),
            format,
        )
        .await?;
        let name = local.file_name().map_or_else(
            || "batch".into(),
            |name| name.to_string_lossy().into_owned(),
        );
        let summary = format!("{} files → {}", jobs.len(), root.display());
        if dry_run {
            println!("{summary}");
            return Ok(());
        }
        eprintln!("{summary}");
        return run_live(
            &transfer.engine()?,
            jobs,
            &root,
            max_jobs,
            &transfer,
            state,
            name,
            stop,
        )
        .await
        .map(drop);
    }

    let endpoint = hub::endpoint()?;
    let reference = if what.starts_with("hf:") {
        hub::parse_short(&what)
            .with_context(|| format!("{what:?} is not hf:org/repo[@revision]"))?
    } else if let Ok(url) = what.parse::<Url>() {
        ensure!(
            matches!(url.scheme(), "http" | "https"),
            "unsupported URL scheme in {what:?}"
        );
        match hub::parse_url(&url, &endpoint)? {
            Some(reference) => reference,
            None => {
                ensure!(include.is_empty(), "patterns only apply to repo pulls");
                return plain(
                    url,
                    destination,
                    into_directory,
                    max_jobs,
                    &transfer,
                    state,
                    dry_run,
                    stop,
                )
                .await;
            }
        }
    } else {
        hub::parse_short(&what).with_context(|| {
            format!("{what:?} is not a file, an http(s) URL, or a Hugging Face repo (org/repo)")
        })?
    };

    let hub = hub::Hub::new(endpoint)?;
    let plan = hub.resolve(reference, &include).await?;
    let (root, layout): (PathBuf, Vec<PathBuf>) = if plan.single_file {
        let file = &plan.files[0];
        let name = file.path.rsplit('/').next().unwrap_or(&file.path);
        let target = match destination {
            Some(path) if into_directory(&path) => path.join(name),
            Some(path) => path,
            None => PathBuf::from(name),
        };
        let parent = target
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
            .to_owned();
        let file_name = target
            .file_name()
            .context("destination needs a file name")?
            .to_owned();
        (parent, vec![PathBuf::from(file_name)])
    } else {
        let root = destination.unwrap_or_else(|| hub::Hub::default_directory(&plan.reference));
        let layout = plan
            .files
            .iter()
            .map(|file| PathBuf::from(&file.path))
            .collect();
        (root, layout)
    };

    let revision = plan.reference.revision.as_deref().unwrap_or("main");
    println!(
        "{} @ {} ({revision})",
        hub.page(&plan.reference),
        &plan.commit[..12]
    );
    let shown = if plan.files.len() <= 20 || dry_run {
        plan.files.len()
    } else {
        12
    };
    for file in &plan.files[..shown] {
        let check = match (&file.sha256, file.withheld) {
            (Some(_), _) => "sha256",
            (None, true) => "hidden",
            (None, false) => "size",
        };
        println!("  {:<60} {:>10}  {check}", file.path, human(file.size));
    }
    if shown < plan.files.len() {
        println!("  … and {} more", plan.files.len() - shown);
    }
    let target = if plan.single_file {
        root.join(&layout[0])
    } else {
        root.clone()
    };
    println!(
        "{} file{}, {} → {}",
        plan.files.len(),
        if plan.files.len() == 1 { "" } else { "s" },
        human(plan.bytes()),
        target.display()
    );
    let withheld = plan.files.iter().any(|file| file.withheld);
    if withheld && !hub.authenticated() {
        let gate = format!(
            "{} is gated: the hub hides its digests and refuses the download without a token.\n\
             1. Accept the terms at {}\n\
             2. Make a read token at {}settings/tokens\n\
             3. Save it to {} (or export {}), then run this again.",
            plan.reference.repo,
            hub.page(&plan.reference),
            hub.endpoint(),
            hub::token_file().map_or_else(
                || "the token file".into(),
                |path| path.display().to_string()
            ),
            hub::TOKEN_ENV,
        );
        if dry_run {
            println!("{gate}");
            return Ok(());
        }
        anyhow::bail!(gate);
    }
    if withheld {
        println!("  (the hub still hides some digests: those files are checked by size only)");
    } else if !hub.authenticated() && hub.endpoint().host_str() == Some("huggingface.co") {
        println!("  (no token: anonymous rate limits apply)");
    }
    if dry_run {
        return Ok(());
    }

    let root = output_root(&root).await?;
    let jobs: Vec<Job> = plan
        .files
        .iter()
        .zip(&layout)
        .map(|(file, relative)| Job {
            sources: vec![file.url.clone()],
            destination: root.join(relative),
            length: Some(file.size),
            sha256: file.sha256.clone(),
            pieces: None,
            peer: Default::default(),
        })
        .collect();
    let mut engine_transfer = transfer;
    engine_transfer.bearer = hub.bearer();
    let name = if plan.single_file {
        layout[0].to_string_lossy().into_owned()
    } else {
        plan.reference.repo.clone()
    };
    let run = run_live(
        &engine_transfer.engine()?,
        jobs,
        &root,
        max_jobs,
        &engine_transfer,
        state,
        name,
        stop,
    )
    .await?;
    if !plan.single_file {
        let provenance = serde_json::json!({
            "version": 1,
            "source": hub.page(&plan.reference),
            "repo": plan.reference.repo,
            "revision": revision,
            "commit": plan.commit,
            "fetched": run.updated,
            "files": plan.files.iter().map(|file| serde_json::json!({
                "path": file.path, "bytes": file.size, "sha256": file.sha256,
            })).collect::<Vec<_>>(),
        });
        tokio::fs::write(
            root.join(".synkrisis.json"),
            serde_json::to_vec_pretty(&provenance)?,
        )
        .await
        .context("write .synkrisis.json")?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn plain(
    url: Url,
    destination: Option<PathBuf>,
    into_directory: impl Fn(&Path) -> bool,
    max_jobs: u16,
    transfer: &TransferOptions,
    state: &Path,
    dry_run: bool,
    stop: &CancellationToken,
) -> Result<()> {
    let name = url
        .path_segments()
        .and_then(|mut segments| segments.next_back())
        .filter(|name| !name.is_empty())
        .map(|name| {
            // A decoded name must stay one plain file name.
            hub::percent_decode(name)
                .ok()
                .filter(|decoded| {
                    !decoded.contains(['/', '\\', '\0']) && decoded != "." && decoded != ".."
                })
                .unwrap_or_else(|| name.to_owned())
        });
    let target = match (destination, name) {
        (Some(path), Some(name)) if into_directory(&path) => path.join(name),
        (Some(path), _) => path,
        (None, Some(name)) => PathBuf::from(name),
        (None, None) => anyhow::bail!("{url} names no file; give a destination"),
    };
    let parent = target
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .to_owned();
    println!("{url} → {}", target.display());
    if dry_run {
        return Ok(());
    }
    let root = output_root(&parent).await?;
    let job = Job {
        sources: vec![url],
        destination: root.join(
            target
                .file_name()
                .context("destination needs a file name")?,
        ),
        length: None,
        sha256: None,
        pieces: None,
        peer: Default::default(),
    };
    let name = target
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    run_live(
        &transfer.engine()?,
        vec![job],
        &root,
        max_jobs,
        transfer,
        state,
        name,
        stop,
    )
    .await
    .map(drop)
}

/// `synkrisis "<magnet>" /dest/` or `synkrisis file.torrent /dest/`: plan, show,
/// then run through the torrent engine under the live-line pattern.
#[allow(clippy::too_many_arguments)]
async fn torrent_simple(
    what: &str,
    destination: Option<PathBuf>,
    into_directory: impl Fn(&Path) -> bool,
    transfer: TransferOptions,
    state: &Path,
    dry_run: bool,
    stop: &CancellationToken,
) -> Result<()> {
    let plan = synkrisis::torrent::plan(what).await?;
    let fallback = plan
        .info_hash
        .as_deref()
        .map(|hash| hash.chars().take(12).collect::<String>())
        .unwrap_or_default();
    let name = plan.name.clone().unwrap_or(fallback.clone());
    if let Some(hash) = &plan.info_hash {
        println!("{} ({hash})", name);
    } else {
        println!("{name}");
    }
    for tracker in &plan.trackers {
        println!("  tracker {tracker}");
    }
    if plan.files.is_empty() {
        println!("  (the file list resolves once peers answer; the link carries metadata)");
    } else {
        let shown = if plan.files.len() <= 20 || dry_run {
            plan.files.len()
        } else {
            12
        };
        for (file, size) in &plan.files[..shown] {
            println!("  {:<60} {:>10}", file, human(*size));
        }
        if shown < plan.files.len() {
            println!("  … and {} more", plan.files.len() - shown);
        }
        println!(
            "  {} file{}, {}",
            plan.files.len(),
            if plan.files.len() == 1 { "" } else { "s" },
            human(plan.files.iter().map(|(_, size)| size).sum())
        );
    }
    if dry_run {
        return Ok(());
    }
    let target = destination.unwrap_or_else(|| PathBuf::from(&name));
    if !into_directory(&target) && plan.files.len() > 1 {
        eprintln!("synkrisis: {} names more than one file; using it as a directory", target.display());
    }
    eprintln!("{} → {}", name, target.display());
    torrent_live(what, target, state, &transfer, name, stop).await?;
    Ok(())
}

/// Run one torrent download with the recorder and live line, then report the gate
/// receipt the way other transfers report theirs.
async fn torrent_live(
    what: &str,
    destination: PathBuf,
    state: &Path,
    transfer: &TransferOptions,
    name: String,
    stop: &CancellationToken,
) -> Result<synkrisis::gate::Receipt> {
    use std::io::{IsTerminal, Write};
    let job = Job {
        sources: Vec::new(),
        destination: destination.clone(),
        length: None,
        sha256: None,
        pieces: None,
        peer: Default::default(),
    };
    let recorder = recorder(state, name.clone(), std::slice::from_ref(&job));
    let live = std::io::stderr().is_terminal() && !transfer.json;
    let started = std::time::Instant::now();
    let printer = progress_printer(transfer.progress, 1, recorder.as_ref());
    let work = synkrisis::torrent::fetch(what, destination, state, stop, &printer);
    tokio::pin!(work);
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    let result = loop {
        tokio::select! {
            result = &mut work => break result,
            _ = tick.tick() => {
                if live && let Some(recorder) = &recorder {
                    let run = recorder.snapshot();
                    let mut stderr = std::io::stderr();
                    let _ = write!(stderr, "\r\x1b[2K  {}", progress_text(&run));
                    let _ = stderr.flush();
                }
            }
        }
    };
    if live {
        eprint!("\r\x1b[2K");
    }
    let receipt = result?;
    if let Some(recorder) = &recorder {
        let ok = Receipt {
            bytes: receipt.files.iter().map(|file| file.bytes).sum(),
            reused_bytes: 0,
            sha256_verified: true,
            piece_hashes_verified: true,
            peer_bytes: 0,
            uploaded_bytes: 0,
            sources: Vec::new(),
        };
        recorder.finished(0, &Ok(ok));
    }
    let bytes: u64 = receipt.files.iter().map(|file| file.bytes).sum();
    let seconds = started.elapsed().as_secs_f64().max(0.001);
    if transfer.json {
        println!("{}", serde_json::to_string(&receipt)?);
    } else {
        println!(
            "Done: {} in {} ({}/s), {} file{} gated",
            human(bytes),
            duration(started.elapsed().as_secs()),
            human((bytes as f64 / seconds) as u64),
            receipt.files.len(),
            if receipt.files.len() == 1 { "" } else { "s" }
        );
        for file in &receipt.files {
            for warning in &file.warnings {
                println!("  ! {}: {warning}", file.name);
            }
        }
    }
    Ok(receipt)
}

/// Run jobs with live status, a one-line progress display on a terminal, and a summary.
#[allow(clippy::too_many_arguments)]
async fn run_live(
    engine: &Engine,
    jobs: Vec<Job>,
    root: &Path,
    max_jobs: u16,
    transfer: &TransferOptions,
    state: &Path,
    name: String,
    stop: &CancellationToken,
) -> Result<runs::Run> {
    use std::io::{IsTerminal, Write};
    let recorder = recorder(state, name, &jobs);
    let live = std::io::stderr().is_terminal() && !transfer.json;
    let started = std::time::Instant::now();
    let work = run_jobs(
        engine,
        jobs,
        root,
        usize::from(max_jobs),
        transfer,
        recorder.as_ref(),
        stop,
        false,
    );
    tokio::pin!(work);
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    let result = loop {
        tokio::select! {
            result = &mut work => break result,
            _ = tick.tick() => {
                if live && let Some(recorder) = &recorder {
                    let run = recorder.snapshot();
                    let mut line = format!("  {}", progress_text(&run));
                    if run.jobs.len() > 1 {
                        let done = run.jobs.iter().filter(|job| job.state == runs::State::Done).count();
                        line += &format!("  [{done}/{} files]", run.jobs.len());
                    }
                    let mut stderr = std::io::stderr();
                    let _ = write!(stderr, "\r\x1b[2K{line}");
                    let _ = stderr.flush();
                }
            }
        }
    };
    if live {
        eprint!("\r\x1b[2K");
    }
    let run = recorder.as_ref().map(runs::Recorder::snapshot);
    result?;
    let Some(run) = run else {
        return Ok(runs::Run {
            version: 1,
            pid: std::process::id(),
            name: String::new(),
            started: 0,
            updated: 0,
            finished: true,
            jobs: Vec::new(),
        });
    };
    let reused: u64 = run.jobs.iter().map(|job| job.reused_bytes).sum();
    let moved = run.bytes().saturating_sub(reused);
    let seconds = started.elapsed().as_secs_f64().max(0.001);
    let verified = run
        .jobs
        .iter()
        .filter(|job| job.verified == Some(true))
        .count();
    let mut summary = format!(
        "Done: {} in {}",
        human(run.bytes()),
        duration(started.elapsed().as_secs())
    );
    if moved > 0 {
        summary += &format!(" ({}/s)", human((moved as f64 / seconds) as u64));
    }
    if reused > 0 {
        summary += &format!(", {} already here", human(reused));
    }
    summary += &format!(", {verified}/{} sha256-verified", run.jobs.len());
    if transfer.json {
        println!("{}", serde_json::to_string(&run)?);
    } else {
        println!("{summary}");
    }
    Ok(run)
}

fn progress_text(run: &runs::Run) -> String {
    let bytes = run.bytes();
    let rate = run.bytes_per_second();
    let mut text = match run.total() {
        Some(total) if total > 0 => format!(
            "{} / {}  {:>3}%",
            human(bytes),
            human(total),
            bytes * 100 / total
        ),
        _ => human(bytes),
    };
    text += &format!("  {}/s", human(rate));
    if let Some(total) = run.total()
        && rate > 0
    {
        text += &format!("  eta {}", duration(total.saturating_sub(bytes) / rate));
    }
    text
}

/// Run a set of jobs under one root, a few at a time, recording each outcome.
#[allow(clippy::too_many_arguments)]
async fn run_jobs(
    engine: &Engine,
    jobs: Vec<Job>,
    root: &Path,
    max_jobs: usize,
    transfer: &TransferOptions,
    recorder: Option<&runs::Recorder>,
    stop: &CancellationToken,
    print_receipts: bool,
) -> Result<()> {
    {
        {
            let mut failed = 0;
            let jobs_at_once = max_jobs.min(jobs.len()).min(transfer.requests()).max(1);
            let pieces_at_once = transfer.requests().div_ceil(jobs_at_once);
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
                    Ok(receipt) if print_receipts => report(&receipt, false)?,
                    Ok(_) => {}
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
            ensure!(failed == 0, "{failed} of the jobs failed");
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
