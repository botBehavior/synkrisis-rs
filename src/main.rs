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
    hub, manifest, runs, sharing,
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
A repo lands in ./<repo>, a file in ./<file name>, unless WHERE says otherwise.\n\
magnet: links and .torrent files run through the torrent engine, staged under the\n\
state directory and delivered through the safe-file gate. `--only PATTERN` (repeatable,\n\
regex over the in-torrent path) downloads single files out of a large torrent.\n\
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
    /// Only torrent files whose in-torrent path matches this regex
    /// (repeatable; the patterns OR together; plain names match as literals).
    #[arg(long, value_name = "PATTERN")]
    only: Vec<String>,
    /// Resolve and list what would be fetched, then stop.
    #[arg(long)]
    dry_run: bool,
    /// Files fetched at once.
    #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u16).range(1..=128))]
    jobs: u16,
    /// Preferred configured registry for repo pulls (e.g. huggingface, openface).
    #[arg(long, value_name = "NAME")]
    registry: Option<String>,
    /// Keep seeding after a torrent download finishes.
    #[arg(long)]
    seed: bool,
    /// Stop seeding after this many seconds.
    #[arg(long, value_name = "SECONDS")]
    seed_seconds: Option<u64>,
    /// Stop seeding after uploading this ratio in thousandths (1000 = 1.0x).
    #[arg(long, value_name = "MILLI")]
    seed_ratio_milli: Option<u64>,
    /// Torrent upload rate cap in bytes per second.
    #[arg(long, value_name = "BYTES_PER_SECOND")]
    upload_limit: Option<u64>,
    /// TCP port for incoming BitTorrent peers (0 = ephemeral).
    #[arg(long, value_name = "PORT")]
    listen_port: Option<u16>,
    #[command(flatten)]
    transfer: TransferOptions,
}

#[derive(Args)]
struct TransferOptions {
    /// Concurrent range requests [default: 16].
    #[arg(long)]
    requests: Option<usize>,
    /// Concurrent requests per origin [default: matches --requests].
    #[arg(long)]
    requests_per_origin: Option<usize>,
    /// Range buffer in bytes [default: one piece per concurrent request].
    #[arg(long)]
    buffer_bytes: Option<usize>,
    /// Piece size in bytes [default: 16 MiB].
    #[arg(long)]
    piece_bytes: Option<usize>,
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
        self.requests.unwrap_or(16)
    }

    fn engine(&self) -> Result<Engine> {
        ensure!(self.timeout_seconds > 0, "timeout must be positive");
        let requests = self.requests();
        let buffer_bytes = self
            .buffer_bytes
            .unwrap_or(16 * 1024 * 1024 * requests.min(128));
        // The piece size defaults to 16 MiB, capped so one piece per concurrent
        // request fits the range buffer — the durable-memory bound then never
        // silently caps the request budget. An explicit --piece-bytes is taken
        // as given and the engine validates the pair.
        let piece_bytes = self
            .piece_bytes
            .unwrap_or((16 * 1024 * 1024).min(buffer_bytes / requests.max(1)));
        let mut network = synkrisis::Network::from_environment()?;
        for scope in &self.auth_env {
            network = network.with_bearer_env(scope)?;
        }
        if let Some((origin, token)) = &self.bearer {
            network = network.with_bearer_token(origin, token.clone())?;
        }
        Engine::with_network(
            Options {
                requests,
                requests_per_origin: self.requests_per_origin.unwrap_or(requests),
                buffer_bytes,
                piece_bytes,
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
        /// Only torrent files whose in-torrent path matches this regex
        /// (repeatable; the patterns OR together; plain names match as literals).
        #[arg(long, value_name = "PATTERN")]
        only: Vec<String>,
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
        /// Include full per-file failure reports.
        #[arg(long, conflicts_with = "json")]
        errors: bool,
    },
    /// Inspect or control a running desktop queue, if enabled in its settings.
    Desktop {
        #[command(subcommand)]
        action: DesktopAction,
    },
    /// Compare every known copy of an artifact. With no name, list what is known.
    Compare {
        /// A name, org/repo, folder, .torrent, magnet or info hash.
        what: Option<String>,
        /// Read your copy and hash it, so matches can be proven.
        #[arg(long)]
        read: bool,
        /// Ask your enabled discovery sources. Sends them the artifact's name.
        #[arg(long)]
        ask: bool,
        #[arg(long)]
        json: bool,
    },
    /// List running local seed workers.
    Shares,
    /// Request a graceful stop by full torrent info hash.
    StopSeed { hash: String },
    /// Seed an existing local directory against a .torrent file, magnet link, or info hash.
    Seed {
        /// Keep the worker running after closing this terminal.
        #[arg(long)]
        background: bool,
        /// Restrict the listener to localhost, without trackers, LAN discovery or DHT.
        #[arg(long)]
        loopback: bool,
        what: String,
        directory: PathBuf,
        #[arg(long, value_name = "SECONDS")]
        seed_seconds: Option<u64>,
        #[arg(long, value_name = "MILLI")]
        seed_ratio_milli: Option<u64>,
        #[arg(long, value_name = "BYTES_PER_SECOND")]
        upload_limit: Option<u64>,
        #[arg(long, value_name = "PORT")]
        listen_port: Option<u16>,
    },
    /// Create a .torrent file and magnet link from a local directory using open trackers.
    CreateTorrent {
        directory: PathBuf,
        #[arg(short, long)]
        output: Option<PathBuf>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long = "tracker")]
        trackers: Vec<String>,
        #[arg(long)]
        piece_bytes: Option<u32>,
    },
    /// Inspect or configure open model registries (huggingface, openface, huggingbay, pirateface, nostrface).
    Registry {
        #[command(subcommand)]
        action: RegistryAction,
    },
}

#[derive(Subcommand)]
enum RegistryAction {
    /// List configured registries and default seeding policy.
    List {
        #[arg(long)]
        json: bool,
    },
    /// Enable a registry provider.
    Enable { name: String },
    /// Disable a registry provider.
    Disable { name: String },
    /// Set a custom HTTP(S) endpoint URL for a registry.
    SetEndpoint { name: String, url: String },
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
    // Keep CLI-first profiles compatible with the desktop queue's privacy check.
    if !state.exists()
        && (cli.simple.what.is_some()
            || matches!(
                cli.command,
                Some(
                    Command::Seed { .. }
                        | Command::CreateTorrent { .. }
                        | Command::Registry { .. }
                        | Command::Fetch { .. }
                        | Command::Batch { .. }
                )
            ))
    {
        let mut create = std::fs::DirBuilder::new();
        create.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            create.mode(0o700);
        }
        create.create(&state)?;
    }
    let Some(command) = cli.command else {
        return match cli.simple.what.clone() {
            Some(what) => simple(cli.simple, what, &state, stop).await,
            None => status(&state, false, false),
        };
    };
    match command {
        Command::Status { json, errors } => status(&state, json, errors)?,
        Command::Compare {
            what,
            read,
            ask,
            json,
        } => compare(&state, what, read, ask, json).await?,
        Command::Shares => {
            let shares = sharing::list(&state)?;
            if shares.is_empty() {
                println!("No local seed workers running");
            }
            for share in shares {
                println!(
                    "{}  {}  {}  {} uploaded  {}",
                    share.hash,
                    if share.ready { "Seeding" } else { "Starting" },
                    if share.background {
                        "background"
                    } else {
                        "foreground"
                    },
                    human(share.uploaded),
                    share.directory.display()
                );
            }
        }
        Command::StopSeed { hash } => {
            sharing::live(&state, &hash)?
                .context("no live worker for this hash")?
                .stop(&state)?;
            println!("Stop requested for {hash}");
        }
        Command::Seed {
            background,
            loopback,
            what,
            directory,
            seed_seconds,
            seed_ratio_milli,
            upload_limit,
            listen_port,
        } => {
            let registry_cfg = synkrisis::registry::RegistryConfig::load(&state)?;
            ensure!(directory.is_dir(), "expected a local directory");
            ensure!(
                !loopback || Path::new(&what).is_file(),
                "loopback requires a local torrent file"
            );
            let hash = synkrisis::torrent::plan(&what)
                .await?
                .info_hash
                .context("missing info hash")?;
            if let Ok(expected) = std::env::var("SYNKRISIS_EXPECTED_HASH") {
                ensure!(
                    hash == expected,
                    "metadata differs from the selected library entry"
                );
            }
            let session = match std::env::var("SYNKRISIS_CHILD_SESSION") {
                Ok(value) if background => {
                    ensure!(
                        value.len() == 32 && value.bytes().all(|b| b.is_ascii_hexdigit()),
                        "invalid session"
                    );
                    ensure!(
                        std::env::var("SYNKRISIS_CHILD_HASH").ok().as_ref() == Some(&hash),
                        "torrent changed during startup"
                    );
                    value
                }
                _ if background => return launch_seed(&state, &hash).await,
                _ => sharing::nonce()?,
            };
            let owner = std::sync::Mutex::new(sharing::Owner::open(
                &state,
                sharing::Share {
                    hash: hash.clone(),
                    session,
                    background,
                    loopback,
                    directory: directory.canonicalize()?,
                    ready: false,
                    uploaded: 0,
                },
            )?);
            let mut seed_cfg = synkrisis::torrent::SeedConfig::from(&registry_cfg.seeding);
            seed_cfg.loopback = loopback;
            seed_cfg.expected_hash = Some(hash);
            seed_cfg.seed_after = true;
            if seed_seconds.is_some() {
                seed_cfg.seed_seconds = seed_seconds;
            }
            if seed_ratio_milli.is_some() {
                seed_cfg.seed_ratio_milli = seed_ratio_milli;
            }
            if upload_limit.is_some() {
                seed_cfg.upload_bytes_per_second = upload_limit;
            }
            if listen_port.is_some() {
                seed_cfg.listen_port = listen_port;
            }
            let name = directory
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| "seed".to_owned());
            let job = Job {
                sources: Vec::new(),
                destination: directory.clone(),
                length: None,
                sha256: None,
                pieces: None,
                peer: Default::default(),
            };
            let recorder = recorder(&state, format!("seed:{name}"), std::slice::from_ref(&job));
            eprintln!("Seeding {} from {}", what, directory.display());
            let failed = AtomicBool::new(false);
            let report = |progress: Progress| {
                if progress.phase == synkrisis::Phase::Seeding
                    && owner
                        .lock()
                        .unwrap()
                        .progress(progress.uploaded_bytes)
                        .is_err()
                {
                    failed.store(true, Ordering::Relaxed);
                    stop.cancel();
                }
                use std::io::{IsTerminal, Write};
                if !background && std::io::stderr().is_terminal() {
                    let _ = write!(
                        std::io::stderr(),
                        "\r  Seeding · {} uploaded",
                        human(progress.uploaded_bytes)
                    );
                }
                if let Some(recorder) = &recorder {
                    recorder.progress(0, &progress);
                }
            };
            let work = synkrisis::torrent::seed_existing(
                &what, directory, &state, &seed_cfg, stop, &report,
            );
            tokio::pin!(work);
            let uploaded = loop {
                tokio::select! {
                    result=&mut work=>match result {
                        Ok(uploaded)=>break uploaded,
                        Err(error)=>{
                            if let Some(recorder)=&recorder {
                                recorder.finished(0,&Err(anyhow::anyhow!("{error:#}")));
                            }
                            return Err(error);
                        }
                    },
                    _=tokio::time::sleep(Duration::from_millis(200)), if !stop.is_cancelled()=>{
                        if owner.lock().unwrap().stopping(){stop.cancel();}
                    }
                }
            };
            ensure!(
                !failed.load(Ordering::Relaxed),
                "could not update live seed status"
            );
            if let Some(recorder) = &recorder {
                recorder.finished(
                    0,
                    &Ok(Receipt {
                        bytes: 0,
                        reused_bytes: 0,
                        sha256_verified: false,
                        piece_hashes_verified: true,
                        peer_bytes: 0,
                        uploaded_bytes: uploaded,
                        sources: Vec::new(),
                    }),
                );
            }
            println!("Seeded {} total", human(uploaded));
        }
        Command::CreateTorrent {
            directory,
            output,
            name,
            trackers,
            piece_bytes,
        } => {
            let output = output.unwrap_or_else(|| {
                let mut path = directory.as_os_str().to_os_string();
                path.push(".torrent");
                PathBuf::from(path)
            });
            let created = synkrisis::torrent::create(
                &directory,
                &output,
                name.as_deref(),
                trackers,
                piece_bytes,
            )
            .await?;
            synkrisis::torrent::upsert_catalog(
                &state,
                synkrisis::torrent::TorrentRecord {
                    name: name.unwrap_or_else(|| {
                        directory
                            .file_name()
                            .map(|n| n.to_string_lossy().into_owned())
                            .unwrap_or_else(|| "artifact".to_owned())
                    }),
                    info_hash: created.info_hash.clone(),
                    magnet: created.magnet.clone(),
                    torrent_path: Some(created.output.canonicalize()?),
                    directory: directory.canonicalize()?,
                    total_bytes: created.total_bytes,
                    uploaded_bytes: 0,
                    seeding: false,
                    updated: 0,
                },
            )?;
            println!("torrent: {}", created.output.display());
            println!(
                "size:    {} (piece {})",
                human(created.total_bytes),
                human(created.piece_bytes as u64)
            );
            println!("hash:    {}", created.info_hash);
            println!("magnet:  {}", created.magnet);
        }
        Command::Registry { action } => {
            let mut cfg = synkrisis::registry::RegistryConfig::load(&state)?;
            match action {
                RegistryAction::List { json } => {
                    if json {
                        println!("{}", serde_json::to_string_pretty(&cfg)?);
                    } else {
                        for entry in &cfg.registries {
                            let status = if entry.enabled {
                                "enabled "
                            } else {
                                "disabled"
                            };
                            println!(
                                "{:<12} [{}] {:<10} {}",
                                entry.name,
                                status,
                                entry.kind.label(),
                                entry.endpoint
                            );
                        }
                        println!(
                            "seeding: enabled={} seed_seconds={:?} ratio_milli={:?} upload_bps={:?} listen_port={:?}",
                            cfg.seeding.enabled,
                            cfg.seeding.seed_seconds,
                            cfg.seeding.seed_ratio_milli,
                            cfg.seeding.upload_bytes_per_second,
                            cfg.seeding.listen_port
                        );
                    }
                }
                RegistryAction::Enable { name } => {
                    cfg.set_enabled(&name, true)?;
                    cfg.save(&state)?;
                    println!("enabled registry {name}");
                }
                RegistryAction::Disable { name } => {
                    cfg.set_enabled(&name, false)?;
                    cfg.save(&state)?;
                    println!("disabled registry {name}");
                }
                RegistryAction::SetEndpoint { name, url } => {
                    cfg.set_endpoint(&name, &url)?;
                    cfg.save(&state)?;
                    println!("updated {name} endpoint to {url}");
                }
            }
        }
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
            only,
            transfer,
        } => {
            if let Some(url) = url
                .as_ref()
                .filter(|url| synkrisis::torrent::source_url(url).is_some())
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
                torrent_live(
                    &what,
                    output,
                    &state,
                    &transfer,
                    name,
                    &synkrisis::torrent::SeedConfig::default(),
                    synkrisis::torrent::only_regex(&only),
                    stop,
                )
                .await?;
                return Ok(());
            }
            ensure!(only.is_empty(), "--only applies to torrent sources");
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
        only,
        dry_run,
        jobs: max_jobs,
        registry,
        seed,
        seed_seconds,
        seed_ratio_milli,
        upload_limit,
        listen_port,
        transfer,
        ..
    } = arguments;
    let transfer = transfer.defaults(16);
    let registry_cfg = synkrisis::registry::RegistryConfig::load(state)?;
    let mut seed_cfg = synkrisis::torrent::SeedConfig::from(&registry_cfg.seeding);
    if seed {
        seed_cfg.seed_after = true;
    }
    if seed_seconds.is_some() {
        seed_cfg.seed_seconds = seed_seconds;
    }
    if seed_ratio_milli.is_some() {
        seed_cfg.seed_ratio_milli = seed_ratio_milli;
    }
    if upload_limit.is_some() {
        seed_cfg.upload_bytes_per_second = upload_limit;
    }
    if listen_port.is_some() {
        seed_cfg.listen_port = listen_port;
    }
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
        let only = synkrisis::torrent::only_regex(&only);
        return torrent_simple(
            &what,
            destination,
            into_directory,
            transfer,
            state,
            dry_run,
            &seed_cfg,
            only,
            stop,
        )
        .await;
    }
    ensure!(only.is_empty(), "--only applies to torrent sources");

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

    let endpoints = registry_cfg.hf_endpoints(registry.as_deref())?;
    let primary_endpoint = endpoints
        .first()
        .map(|(_, url)| url.clone())
        .unwrap_or(hub::endpoint()?);
    let reference = if what.starts_with("hf:") {
        hub::parse_short(&what)
            .with_context(|| format!("{what:?} is not hf:org/repo[@revision]"))?
    } else if let Ok(url) = what.parse::<Url>() {
        ensure!(
            matches!(url.scheme(), "http" | "https"),
            "unsupported URL scheme in {what:?}"
        );
        match hub::parse_url(&url, &primary_endpoint)? {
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

    let pin_single = registry.is_some() || std::env::var_os("HF_ENDPOINT").is_some();
    let (hub, plan) = if pin_single || endpoints.len() <= 1 {
        let hub = hub::Hub::new(primary_endpoint)?;
        let plan = hub.resolve(reference, &include).await?;
        (hub, plan)
    } else {
        let mut last_error = None;
        let mut resolved = None;
        for (name, ep) in &endpoints {
            let candidate = hub::Hub::new(ep.clone())?;
            match candidate.resolve(reference.clone(), &include).await {
                Ok(plan) => {
                    resolved = Some((candidate, plan));
                    break;
                }
                Err(error) => {
                    let msg = format!("{error:#}");
                    if msg.contains("HTTP 401") || msg.contains("HTTP 403") {
                        return Err(error);
                    }
                    eprintln!("synkrisis: registry {name} failed ({msg}), trying next...");
                    last_error = Some(error);
                }
            }
        }
        match resolved {
            Some(pair) => pair,
            None => return Err(last_error.context("no configured registry resolved the repo")?),
        }
    };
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
            // Never write over a file the release itself ships under this name.
            root.join(
                if plan.files.iter().any(|file| file.path == ".synkrisis.json") {
                    synkrisis::artifact::NOTES[0]
                } else {
                    synkrisis::artifact::NOTES[1]
                },
            ),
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
    seed: &synkrisis::torrent::SeedConfig,
    only: Option<String>,
    stop: &CancellationToken,
) -> Result<()> {
    let plan = tokio::select! {
        plan = synkrisis::torrent::plan(what) => plan?,
        _ = stop.cancelled() => return Err(synkrisis::Cancelled.into()),
    };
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
        // The same unanchored match librqbit applies, so the preview shows what
        // --only would actually select — including when padding shifts file ids.
        let selected: Option<Vec<&(String, u64)>> = only.as_deref().and_then(|regex| {
            let compiled = regex::Regex::new(regex).ok()?;
            Some(
                plan.files
                    .iter()
                    .filter(|(file, _)| compiled.is_match(file))
                    .collect(),
            )
        });
        if let Some(selected) = &selected {
            ensure!(
                !selected.is_empty(),
                "--only matched none of the torrent's files"
            );
            println!(
                "  {} of {} files match --only",
                selected.len(),
                plan.files.len()
            );
            let shown = if selected.len() <= 20 || dry_run {
                selected.len()
            } else {
                12
            };
            for (file, size) in selected.iter().take(shown) {
                println!("    {:<58} {:>10}", file, human(*size));
            }
            if shown < selected.len() {
                println!("    … and {} more", selected.len() - shown);
            }
            let bytes: u64 = selected.iter().map(|(_, size)| *size).sum();
            println!(
                "  {} file{}, {}",
                selected.len(),
                if selected.len() == 1 { "" } else { "s" },
                human(bytes)
            );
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
    }
    if dry_run {
        return Ok(());
    }
    let target = destination.unwrap_or_else(|| PathBuf::from(&name));
    if !into_directory(&target) && plan.files.len() > 1 {
        eprintln!(
            "synkrisis: {} names more than one file; using it as a directory",
            target.display()
        );
    }
    eprintln!("{} → {}", name, target.display());
    torrent_live(what, target, state, &transfer, name, seed, only, stop).await?;
    Ok(())
}

/// Run one torrent download with the recorder and live line, then report the gate
/// receipt the way other transfers report theirs.
#[allow(clippy::too_many_arguments)]
async fn torrent_live(
    what: &str,
    destination: PathBuf,
    state: &Path,
    transfer: &TransferOptions,
    name: String,
    seed: &synkrisis::torrent::SeedConfig,
    only: Option<String>,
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
    let work =
        synkrisis::torrent::fetch_with_seed(what, destination, state, seed, only, stop, &printer);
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
    let receipt = match result {
        Ok(receipt) => receipt,
        Err(error) => {
            let result = Err(error);
            if let Some(recorder) = &recorder {
                recorder.finished(0, &result);
            }
            return result.map(|_: Receipt| unreachable!());
        }
    };
    if let Some(recorder) = &recorder {
        let ok = Receipt {
            bytes: receipt.files.iter().map(|file| file.bytes).sum(),
            reused_bytes: 0,
            sha256_verified: true,
            // The gate hashes the delivered bytes; only a session that hash-checked
            // every piece against the metadata (a fresh download, not a resumed
            // fastresume bitmap) may claim the piece hashes were verified.
            piece_hashes_verified: receipt.piece_check == Some("full"),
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
            let pieces_at_once = transfer.requests();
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

fn status(state: &Path, json: bool, errors: bool) -> Result<()> {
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
    let mut order: Vec<_> = runs.iter().collect();
    order.sort_by_key(|l| l.run.finished || l.interrupted);
    let mut failures = 0;
    for listed in order {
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
        if failed > 0 && !run.finished {
            line += &format!("  {failed} failed")
        }
        println!("{line}");
        failures += failed;
        if !errors {
            continue;
        }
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
    if failures > 0 && !errors {
        println!("Run synkrisis status --errors for per-file failure reports.")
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

async fn launch_seed(state: &Path, hash: &str) -> Result<()> {
    use std::process::{Command, Stdio};
    ensure!(
        sharing::live(state, hash)?.is_none(),
        "already sharing {hash}"
    );
    let session = sharing::nonce()?;
    let mut cmd = Command::new(std::env::current_exe()?);
    cmd.args(std::env::args_os().skip(1))
        .env("SYNKRISIS_CHILD_SESSION", &session)
        .env("SYNKRISIS_CHILD_HASH", hash)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // SAFETY: setsid is async-signal-safe and does not touch parent state.
        unsafe {
            cmd.pre_exec(|| {
                if libc::setsid() == -1 {
                    Err(std::io::Error::last_os_error())
                } else {
                    Ok(())
                }
            });
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x00000008 | 0x00000200);
    }
    let mut child = cmd.spawn()?;
    for _ in 0..200 {
        if let Some(status) = child.try_wait()? {
            anyhow::bail!("seed worker exited during startup ({status})")
        }
        if sharing::live(state, hash)?.is_some_and(|s| s.session == session) {
            println!(
                "Background worker started for {hash}. Check with synkrisis shares. Stop with synkrisis stop-seed {hash}"
            );
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let _ = child.kill();
    let _ = child.wait();
    anyhow::bail!("worker did not register within 10 seconds")
}

async fn compare(
    state: &Path,
    what: Option<String>,
    read: bool,
    ask: bool,
    json: bool,
) -> Result<()> {
    use synkrisis::artifact::{self, bytes};
    let mut all = artifact::list(state)?;
    let Some(what) = what else {
        for item in &all {
            let result = item.compare(&item.recall(state));
            println!(
                "{}  {}  {}",
                item.repo.as_ref().unwrap_or(&item.name),
                bytes(result.total),
                result.headline
            );
        }
        return Ok(());
    };
    let at = artifact::open(&mut all, &what)?;
    if ask {
        let sources = synkrisis::index::load(&state.join("discovery.json"))?;
        let (found, errors) = artifact::ask(state, &all[at], sources).await;
        for error in errors {
            eprintln!("{error}");
        }
        all[at] = found;
    }
    artifact::save(state, &all)?;
    let item = &all[at];
    let readings = if read {
        let stop = std::sync::atomic::AtomicBool::new(false);
        let started = std::time::Instant::now();
        let last = std::sync::atomic::AtomicU64::new(0);
        let progress = |done: u64, total: u64| {
            let step = done * 20 / total.max(1);
            if last.swap(step, std::sync::atomic::Ordering::Relaxed) != step {
                let rate = done as f64 / started.elapsed().as_secs_f64().max(0.001);
                eprintln!(
                    "read {} of {}, {}/s",
                    bytes(done),
                    bytes(total),
                    bytes(rate as u64)
                );
            }
        };
        item.read(
            state,
            &artifact::Watch {
                stop: &stop,
                progress: &progress,
            },
        )?
    } else {
        item.recall(state)
    };
    let result = item.compare(&readings);
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "version": 1, "artifact": item, "comparison": result,
            }))?
        );
        return Ok(());
    }
    println!(
        "{}  {}",
        item.repo.as_ref().unwrap_or(&item.name),
        bytes(result.total)
    );
    println!("{}", result.headline);
    for lane in &result.lanes {
        println!("  {:<18}{}", item.copies[lane.copy].source, lane.note);
    }
    Ok(())
}
