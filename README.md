# Synkrisis

Synkrisis is a Rust downloader for large files, batches, and mirrored artifacts. The CLI and Iced desktop share range scheduling, durable checkpoints, and artifact verification.

## Build and run

```sh
cargo build --locked --features desktop --bins
cargo run --locked --bin synkrisis -- fetch https://example.org/artifact -o artifact
cargo run --locked --features desktop --bin synkrisis-desktop
```

The CLI exits with 0 on success, 1 on a transfer or control failure, 2 for invalid command-line usage, and 130 after Ctrl+C.

Use `--mirror` for alternate sources, `--sha256` for a trusted artifact digest, and `--length` for an expected size. The CLI exposes global and per-origin request limits, concurrent batch jobs, piece size, download buffer size, timeouts, and a shared `--bandwidth` cap in bytes per second. The startup defaults also honor the HTTP proxy environment through the HTTP client. Use `--json` for machine-readable transfer receipts and add `--progress` to stream versioned progress events. Source totals attribute accepted bytes to the serving origin or peer. Checkpointed bytes kept from earlier runs are reported separately.

```sh
synkrisis batch manifest.json --output-dir ./downloads --json
synkrisis batch release.meta4 --format metalink --output-dir ./downloads
```

A JSON batch uses `{"version":1,"jobs":[...]}`. Each job has a relative `path`, a `sources` array, and optional `length`, `sha256`, `pieces`, and `peer` fields. A piece table uses `{"bytes":4194304,"sha256":[...]}` with hashes in file order, including the final short piece. Metalink 4 imports HTTP(S) mirrors and SHA-256 whole-file or piece hashes.

Verified destinations can be reused on rerun. For unfinished transfers, Synkrisis reuses recorded ranges when the digest or strong source validator and the checkpoint geometry match. With a trusted piece table, Synkrisis rechecks staged pieces and refetches only those that fail verification. Downloads without range support stream into staging. Those streams restart from the beginning if interrupted. Keep the staging files until the transfer finishes. Current publication requires a destination filesystem that supports hard links.

For gated origins, `--auth-env https://host.example=ARTIFACT_TOKEN` reads the bearer token from the named environment variable. The desktop worker and CLI also read `SYNKRISIS_AUTH_ENV` as a semicolon-separated list of these mappings. CLI flags override mappings for the same origin. Credentials stay in memory and are restricted to the HTTPS origin that initiated the request. The engine honors `Retry-After` on throttled origins up to 60 seconds.

Known-size transfers check free space before discarding existing staging state. Quotas or another process can still exhaust space during a transfer. Fix the storage condition and rerun with the same destination to reuse durable ranges.

## The short form

```sh
synkrisis org/repo                         # whole Hugging Face repo → ./repo
synkrisis org/repo '*Q4_K_M*' /data/models/x # matching files, into a chosen directory
synkrisis https://huggingface.co/org/repo/blob/main/file.gguf models/
synkrisis hf:datasets/org/set@v1.0 --dry-run # resolve and list, fetch nothing
synkrisis https://example.org/file.tar.zst   # any URL → ./file.tar.zst
synkrisis release.meta4 out/                 # a manifest runs as a batch
synkrisis                                    # what is transferring now, what finished
```

Hub pulls resolve the revision to one commit and fetch every file from it. LFS files are verified against the hub's SHA-256. Small files are checked by size. A repo pull leaves `.synkrisis.json` with the commit and file list. Gated repos need the terms accepted on the repo page and a token in `HF_TOKEN` or `~/.cache/huggingface/token` (`$HF_HOME/token`). The token goes to the hub origin over HTTPS only. `HF_ENDPOINT` points at another hub. The short form defaults to 16 concurrent requests and 4 files at once.

Every transfer, from either form, writes live status under the profile's `runs/` directory. Bare `synkrisis` and the desktop both read it.

## Desktop and local CLI access

In the desktop, choose a direct download or a batch manifest, enter the destination, and start the job. Pause and resume use the same checkpoints as the CLI. Closing the last window checkpoints and pauses jobs by default. **Continue after closing** keeps pending work running locally, and opening the desktop again reconnects to that queue. **Transfer limits** sets request concurrency, per-origin concurrency, buffer and range size, timeout, and download bandwidth. Pause active and queued jobs before applying new limits. Changing piece size may invalidate a checkpoint when the job supplies no explicit piece table.

**Allow CLI control** is a separate desktop switch and is disabled by default. When enabled, `synkrisis desktop status`, `add`, `pause`, `resume`, and `remove` operate on that queue. Removing a queue entry leaves the artifact on disk. Both binaries accept a state-directory override for isolated profiles and fixture runs. The service uses a same-user Unix socket on Linux or a local, user-restricted named pipe on Windows. Queue persistence omits source URLs with query strings or fragments. Re-enter those sources when a job needs a new URL after reopening.

## Peer profiles

Peer clients fetch individually verified pieces through explicit endpoints. A compatible source serves `GET /v1/<artifact-id>/<piece-index>` with the piece bytes and a content length. The built-in server speaks HTTP and binds to loopback with an ephemeral port by default. Use a specific `bind` address to share with another machine, and give that machine the endpoint printed by the CLI or shown in the desktop. The receiving side needs the same trusted piece table and artifact length. A normal HTTP mirror can still fill a piece a peer fails to supply.

Save the profile as JSON or place its fields directly on a JSON batch job. Top-level fields are `length`, `pieces`, and `peer`. Pass it to `synkrisis fetch --peer-profile profile.json --output artifact` or enter the profile path in the desktop’s direct-download form. The peer options are:

| Field | Meaning |
| --- | --- |
| `receive` | Fetch from the configured `endpoints`, with `receive_requests` controlling peer concurrency. |
| `upload_during` | Serve durable pieces while a segmented transfer is active. |
| `seed_after` | Serve verified pieces after completion, or seed an existing file that passes verification. |
| `bind` | Local address and port for sharing. Default `127.0.0.1:0`. |
| `upload_bytes_per_second`, `max_upload_bytes` | Upload rate and total upload budget for the job. |
| `seed_seconds`, `seed_ratio_milli` | Post-completion time and optional ratio cap. A ratio of `1000` allows one artifact’s worth of bytes. |

Receiving, upload during transfer, and post-completion seeding are independently off by default. Use **Stop sharing** or `synkrisis desktop stop-sharing <id>` to stop that job’s uploads without cancelling its download. Without background permission, closing the last desktop window also stops any seeding. Peer discovery and BitTorrent interoperability are future transport work.

## Verification and handoff

```sh
cargo fmt --check
cargo test --locked --features desktop -- --test-threads=2
```

Tests use loopback origins and peer endpoints with deterministic data. Set `SYNKRISIS_TEST_ROOT` to an allowed fixture directory. When running cross-built Rust test executables directly, set `SYNKRISIS_TEST_BINARY` and `SYNKRISIS_TEST_DESKTOP_BINARY` to the copied executables on the test host.

Benchmarking, adaptive performance tuning, installer packaging, and public release provenance belong to the next phase. Compare tuned aria2 and Synkrisis on the same host through verified completion and after equivalent interruptions. Treat provider-specific workloads, including Ergo, as external benchmarks.
