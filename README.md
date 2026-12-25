# Synkrisis

Synkrisis is a Rust downloader for large files, batches, and mirrored artifacts. The CLI and Iced desktop share range scheduling, durable checkpoints, and artifact verification. The desktop finds things across the indexes you choose, downloads them, keeps them in a library and shares them back.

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

## Desktop

`synkrisis-desktop` has one bar for a search, a link, a magnet or the path of a folder you already have, and three pages: **Library**, **Discover** and **Settings**. Each release is drawn as its swarm: the ring is your copy, each light is one seeder, and gold is you sharing.

- **Discover** searches the sources switched on in Settings. None are provided. They are contacted only when you search or open Discover.
- **Library** lists what you have and what is arriving. Pause and resume continue from the pieces already on disk. Workers keep going when the window closes.
- **Share** checks every piece on disk before offering any, then joins the swarm that carries the release or starts a new one. Nothing is shared until you ask. While you share, other people in the swarm can see your internet address. Whatever you were sharing comes back online the next time the window opens.
- Removing something from the library keeps its files.

The desktop runs the `synkrisis` binary beside it, so install the two together. One window can have a library open at a time. It keeps its own library in the profile, separate from the queue described below, and `synkrisis desktop` does not control it. Pausing is not built for Windows yet.

Not built yet: filling one download from HTTP and a swarm together, and git repositories.

## Queue desktop and local CLI access

`synkrisis-queue` is the earlier queue window and the service behind `synkrisis desktop`.

In the queue desktop, choose a direct download or a batch manifest, enter the destination, and start the job. Pause and resume use the same checkpoints as the CLI. Closing the last window checkpoints and pauses jobs by default. **Continue after closing** keeps pending work running locally, and opening the desktop again reconnects to that queue. **Transfer limits** sets request concurrency, per-origin concurrency, buffer and range size, timeout, and download bandwidth. Pause active and queued jobs before applying new limits. Changing piece size may invalidate a checkpoint when the job supplies no explicit piece table.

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

Tests use loopback origins and peer endpoints with deterministic data. Set `SYNKRISIS_TEST_ROOT` to an allowed fixture directory. When running cross-built Rust test executables directly, set `SYNKRISIS_TEST_BINARY` and `SYNKRISIS_TEST_QUEUE_BINARY` to the copied executables on the test host.

Benchmarking, adaptive performance tuning, installer packaging, and public release provenance belong to the next phase. Compare tuned aria2 and Synkrisis on the same host through verified completion and after equivalent interruptions. Treat provider-specific workloads, including Ergo, as external benchmarks.

## Queue desktop workspace and independent seeds

**Transfers** shows desktop jobs and recent CLI runs. Ctrl+N opens a transfer draft.
Escape closes it. Use **Settings** for queue behavior and transfer limits.
**Activity** contains the CLI rate history. **Library** filters the local torrent
catalog and completed desktop queue entries. Removing a completed queue entry
also removes that reference from Library. Catalog entries describe recorded paths
and may refer to files that have moved.

**Discover** starts empty. Use **Manage sources** to add a name, an API
type and a public HTTPS address. Check the sources to query. Changes are
session-only until you choose **Save sources**. The file defaults to
`<state>/discovery.json`. Use `--discovery-sources PATH` for a separate list.
These settings are independent of the download mirrors in Sources.
Use only trusted endpoints without API keys or credentials.

```json
[
  {"name":"My index","kind":"torznab","endpoint":"https://index.example/api","enabled":true},
  {"name":"My feed","kind":"json","endpoint":"https://index.example/catalog.json","enabled":false}
]
```

- A tracker announce address needs a separate searchable index. Torznab
  uses the search endpoint and RSS item links. JSON feeds are arrays of
  objects with name, url and optional size (bytes), seeds, downloads and
  trendingScore. JSON feeds and NostrFace archive summaries filter locally.
- Model catalog adapters accept the base URL and one of `hub`, `open_face`,
  `hugging_bay`, `nostr_face` or `bit_face` (Bit Face's `api/v1/models`:
  server-side `q` search, revision-pinned releases, v1 and v2 torrent twins
  with seeder counts). Search and Trending contact checked sources
  on demand. A query goes to selected search APIs. Leave the query empty
  for general trends. Results alternate sources by rank. Rankings reflect
  provider trend scores, current seed counts, downloads or feed order within
  the returned sample. They do not measure global growth. Up to 24 sources,
  four parallel requests, 8 MiB per response, at most 100 displayed per source.
- **For me** ranks returned names using matching words from local catalog,
  queue and recent run names. Suggested terms fill the search field locally.
  Select Search to submit. No history is uploaded automatically.
- Hub results can browse reported files and open a transfer draft pinned to
  a reported revision. Other adapters copy links for review. Names alone
  cannot establish identity or integrity. Metadata requests have no Hub
  bearer token. Downloads use the engine's own origin credentials.

Discovery shows up to six linked torrents from your catalog before the
first query. **Copy magnet** copies the link without opening a peer session.
When a result reports the same BitTorrent v1 info hash as a catalog record,
**In Library** opens that record. Two releases can share a name and almost
all their bytes while having different info hashes. A catalog record alone
does not prove possession. Links without local torrent metadata are references.
The sharing worker rechecks the actual files on startup. BEP 47 padding
entries are virtual and require no files in the model folder.

For a model you have permission to distribute, create a torrent or use an
existing one. The following seed command makes the selected data available to
network peers. Use a local torrent file and add `--loopback` for a local test.

```sh
synkrisis create-torrent ./model --output ./model.torrent
synkrisis seed --background ./model.torrent ./model
synkrisis shares
synkrisis stop-seed FULL_40_CHARACTER_INFO_HASH
```

The launcher acknowledges registration. The directory is the torrent's own
root folder — its direct contents are the torrent's file list, exactly as a
download lays them out; pass the released folder itself, not its parent. Check
**Sharing** or `synkrisis shares` for the transition from Starting to Seeding
after piece checks. A live seed
does not imply that a remote peer can reach its listener. When testing on
localhost, use a specific `--listen-port` for the peer to connect to.

Without `--background`, the foreground CLI owns the seed. With it, a detached
worker stays running after the terminal or desktop closes. This does not
install a login service or restart after a crash, logout or reboot. Explicit
time and ratio limits still apply. Stopping leaves the local files intact.
Only standalone seed workers appear in `shares`. Post-download uploads on
other transfers remain part of those transfers.

Keep matching CLI and desktop binaries together. Library can start a background
seed after confirmation for records with absolute torrent and directory paths.
Both binaries accept `--state-dir` or `SYNKRISIS_STATE_DIR`. On Unix the desktop
needs a user-private profile. Existing directory permissions are preserved.

### Inspecting a transfer

Overview keeps active transfers in view. Needs attention groups failures by
transfer. Open Report to review causes, then View report for a sample or
Files for individual messages. Raw reports may contain sensitive URLs.
Recent shows compact history. The CLI also keeps errors short by default.
Use `synkrisis status --errors` to see original messages.

Select a row to inspect the whole transfer. Files puts failures first
and includes individual queue controls. Sources breaks down reported
origin bytes. Speed samples rates during selection. Close or Escape restores
the queue. Search matches names, paths and torrent hashes. Click a column
heading to sort. The table renders a small window around the visible rows.

A command-line batch or newly added desktop manifest counts as one transfer.
Existing ungrouped jobs retain their original identities. New multi-job
queue records contain a batch ID. Older builds with strict queue readers
cannot open these records, so use separate state directories for testing.
Library includes completed desktop jobs and recorded torrents. Sharing
joins live workers by hash. A catalog entry alone never implies a live seed.

The blue and mint strips share a byte axis. Blue shows local density.
Mint estimates advertised coverage from the last responding Synkrisis peer
per file or a full connected torrent seed. Unknown areas are dark. Amber
marks regions absent locally and at the reporting peer. Other sources may
have those pieces. The torrent engine exposes checked local pieces and
full seeds, but no per-piece partial peer maps. HTTP mirrors alone leave
availability unknown. Large files aggregate piece groups. Without a piece
map, the display uses average file progress across that file's span.
Hover for the approximate byte interval and coverage. A transfer with
unknown total size reports bytes until the size is available.

The progress and run-status formats now accept an optional `piece_map`.
Successful Synkrisis peer responses include `X-Synkrisis-Have` with at most
128 hexadecimal coverage levels in file order. Zero denotes an empty group,
f a complete group and intermediate values partial coverage. This hint is
informational only. Receiving still requires the expected piece digest.
