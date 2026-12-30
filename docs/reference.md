# Reference

Run `synkrisis <command> --help` for every option of a command.

## Direct downloads

```sh
synkrisis fetch https://a.example/file --mirror https://b.example/file \
  --sha256 DIGEST --output ./file
```

| Option | Meaning |
| --- | --- |
| `--mirror` | Another source for the same file. Repeatable. |
| `--sha256`, `--length` | The digest and size to require. |
| `--requests`, `--requests-per-origin` | Parallel requests, in total and per host. |
| `--piece-bytes`, `--buffer-bytes` | Size of each piece, and the memory used for buffering. |
| `--bandwidth` | Download cap in bytes per second. |
| `--auth-env https://host=NAME` | Send the token in environment variable `NAME` to that host only. |
| `--json`, `--progress` | A machine-readable receipt, and progress events while running. |

The usual proxy environment variables are honored. `SYNKRISIS_AUTH_ENV` holds a semicolon-separated list of `--auth-env` mappings; the command line wins when both name a host.

Exit codes are 0 for success, 1 for a failed transfer, 2 for invalid usage and 130 after Ctrl+C.

## Resuming

Run the same command with the same destination. Pieces already on disk are reused when the digest, or the server's own version tag, still matches. With a piece table, each piece is checked again and only the bad ones are fetched. Servers that don't support ranges start from the beginning. Keep the staging files beside the destination until the download finishes. The destination needs a filesystem with hard links.

## Batches

```sh
synkrisis batch manifest.json --output-dir ./downloads
synkrisis batch release.meta4 --format metalink --output-dir ./downloads
```

```json
{
  "version": 1,
  "jobs": [
    {
      "path": "model.bin",
      "sources": ["https://a.example/model.bin", "https://b.example/model.bin"],
      "length": 8388608,
      "sha256": "..."
    }
  ]
}
```

`length`, `sha256`, `pieces` and `peer` are optional. A piece table is `{"bytes":4194304,"sha256":["...", "..."]}`, in file order and including the short last piece. Metalink 4 files bring their own mirrors and hashes.

## Torrent selection

A large torrent does not have to arrive whole. `--only PATTERN` downloads just the files whose in-torrent path matches the regex; repeat the flag and the patterns OR together. A plain name works — a pattern that is not a valid regex is matched as a literal.

```sh
synkrisis big.torrent --only 'fg-03\.bin' ./out       # one file of a repack
synkrisis big.torrent --only 'weights/' --seed ./out  # one subtree, then share it
```

Files outside the selection are filtered out before the safe-file gate, so they neither block a delivery nor get scanned. The receipt beside the files records the selection, and whether the piece hashes were checked in full (`piece_check: "full"`) or only re-sampled after a resume (`"sampled"`).

## Sharing

`synkrisis seed` takes a torrent and the folder that holds its files. Pass the released folder itself, not its parent. It reads every piece before going online.

| Option | Meaning |
| --- | --- |
| `--background` | Keep sharing after the terminal closes. It does not survive a restart. |
| `--loopback` | This computer only: no trackers, no DHT, no local discovery. For testing. |
| `--upload-limit` | Upload cap in bytes per second. |
| `--seed-seconds`, `--seed-ratio-milli` | Stop after this long, or after this ratio (1000 is 1.0). |

Downloading a torrent does not share it afterwards unless you add `--seed`.

## Hugging Face mirrors

`synkrisis registry list` shows the hubs used for `org/repo` downloads. huggingface.co is tried first and OpenFace second. `enable`, `disable` and `set-endpoint` change them, and `--registry NAME` picks one for a single run.

This list is separate from the desktop app's search sources.

## Search sources

The desktop app reads `discovery.json` in its profile folder. Settings edits the same file.

```json
[
  {"name": "My index", "kind": "torznab", "endpoint": "https://index.example/api", "enabled": true},
  {"name": "My feed", "kind": "json", "endpoint": "https://index.example/catalog.json", "enabled": false}
]
```

`kind` is one of `hub`, `open_face`, `hugging_bay`, `nostr_face`, `bit_face`, `torznab` or `json`. Addresses must be HTTPS, without credentials or a query. A JSON feed is an array of objects with `name` and `url`, and optionally `size` in bytes, `seeds`, `downloads` and `trendingScore`.

A matching name does not prove that two releases are the same files. `synkrisis compare NAME --read` reads your copy and shows which of the other copies it knows about match it.

## Direct peers

Two machines can pass verified pieces to each other over HTTP without a torrent. Save a profile with `length`, `pieces` and `peer`, and use `synkrisis fetch --peer-profile profile.json --output file`, or put the same fields on a batch job. Both sides need the same piece table.

| `peer` field | Meaning |
| --- | --- |
| `receive`, `endpoints`, `receive_requests` | Fetch pieces from these addresses, this many at once. |
| `upload_during` | Serve finished pieces while still downloading. |
| `seed_after` | Serve the file once it is complete and verified. |
| `bind` | Address to listen on. Default `127.0.0.1:0`, this computer only. |
| `upload_bytes_per_second`, `max_upload_bytes` | Upload rate and total. |
| `seed_seconds`, `seed_ratio_milli` | When to stop sharing. |

Receiving and sharing are both off by default.

## Profiles

State lives in one private folder, by default `~/.local/share/synkrisis` on Linux. Every program accepts `--state-dir` or `SYNKRISIS_STATE_DIR` to use another.

## The queue window

`synkrisis-queue` is an earlier desktop app, built with `--features desktop`. It runs direct downloads and batches through a queue that `synkrisis desktop status`, `add`, `pause`, `resume` and `remove` can control once **Allow CLI control** is on. It does not share a library with `synkrisis-desktop`.

## Source layout

| Path | What it is |
| --- | --- |
| `src/http.rs`, `src/checkpoint.rs` | Ranged downloads and resuming |
| `src/hub.rs`, `src/registry.rs` | Hugging Face repositories and mirrors |
| `src/torrent.rs`, `src/sharing.rs`, `src/gate.rs` | Torrents, background sharing, checks on finished files |
| `src/index.rs` | Search sources |
| `src/artifact.rs` | What is known about each release, and which copies match |
| `src/desk.rs`, `src/bin/window/` | The desktop app's library and window |
| `src/bin/desktop.rs`, `src/bin/desktop/` | The queue window |
| `src/bin/lens/` | An experimental viewer for comparing copies, built with `--features lens` |

Tests put their files in the system temporary folder. Set `SYNKRISIS_TEST_ROOT` to use another. For cross-built tests, set `SYNKRISIS_TEST_BINARY` and `SYNKRISIS_TEST_QUEUE_BINARY` to the copied programs.
