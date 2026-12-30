# Synkrisis

Find it, get it fast, keep it, and keep it online.

Synkrisis downloads large things from anywhere: Hugging Face repositories, plain links and mirrors, magnets and torrents. It keeps them in a library you own and lets you share them back, so open models stay available when a single host doesn't. It comes as a desktop app and a command line, both written in Rust.

![Searching five sources at once. Each release is drawn as its swarm, one light per seeder.](docs/discover.png)

## What it does

- **Finds.** One search across the indexes you choose, with copies of the same release gathered into one row. See what's trending and what needs seeders.
- **Gets.** Downloads in parallel pieces from several mirrors at once. Stop at any point and carry on from the pieces already on disk.
- **Checks.** Files are verified against the SHA-256 or torrent pieces their source publishes, or by size when that is all it gives. Torrent downloads are also checked for contents that don't match their file type, and scanned with ClamAV if you have it.
- **Keeps.** A library of what you have and where it is. Removing something from the library leaves its files alone.
- **Shares.** Puts a release back online with one button. Your copy is checked piece by piece before any of it is offered.

## Build

You need a current stable [Rust](https://rustup.rs) toolchain and a C compiler. It is developed and tested on Linux with Rust 1.100.

```sh
git clone https://github.com/botBehavior/synkrisis-rs
cd synkrisis-rs
cargo build --release --locked --features desktop --bin synkrisis --bin synkrisis-desktop
```

Both programs land in `target/release`. Keep them in the same folder: the desktop app starts `synkrisis` to do its transfers.

For the command line alone, use `cargo build --release --locked --bin synkrisis`.

## Desktop

Run `synkrisis-desktop`. The bar at the top takes a search, a link, a magnet, or the path of a folder you already have.

The app comes with no search sources. Add them under **Settings**; it understands Hugging Face, OpenFace, Hugging Bay, NostrFace, Bit Face, any Torznab index, and plain JSON feeds. They are contacted only when you search or open **Discover**.

Each release is drawn as its swarm. The ring is your copy, filling in as pieces arrive. Each light is one seeder. Gold is you, sharing.

Transfers keep going when you close the window.

## Command line

```sh
synkrisis org/repo                          # a whole Hugging Face repo, into ./repo
synkrisis org/repo '*Q4_K_M*' ./models      # only the files that match
synkrisis https://example.org/file.tar.zst  # any link
synkrisis 'magnet:?xt=urn:btih:...'         # a magnet or .torrent file
synkrisis big.torrent --only 'fg-03\.bin' ./out   # one file out of a large torrent
synkrisis org/repo --dry-run                # list what would be fetched, then stop
synkrisis                                   # what is running and what finished
```

A repository is pinned to one commit, so an update halfway through can't mix versions. For gated repositories, accept the terms on the repo page, then set `HF_TOKEN` or log in with `hf auth login`. The token is sent only to huggingface.co, or to the hub you name in `HF_ENDPOINT`.

Share something from the command line:

```sh
synkrisis create-torrent ./model --output ./model.torrent
synkrisis seed --background ./model.torrent ./model
synkrisis shares
synkrisis stop-seed INFO_HASH
```

Mirrors, batch files, bandwidth limits, tokens for other hosts and the rest are in the [reference](docs/reference.md), and `synkrisis --help` lists every option.

## Privacy

- Nothing is shared until you ask. While you share, or download from a swarm, other people in it can see your internet address.
- Something you share from the desktop app comes back online the next time you open the app, until you press **Stop sharing**.
- `create-torrent` lists five public trackers unless you name your own with `--tracker`. The desktop app adds only the trackers you put in Settings.
- If huggingface.co can't find a repository, a download asks OpenFace next, which tells OpenFace the name. Turn that off with `synkrisis registry disable openface`.

## Status

This is an early release, version 0.1. Not built yet:

- Filling one download from the web and a swarm at the same time.
- Git repositories: cloning, seeding, and a shared index of them.
- Pausing on Windows. The desktop app has not been tested on Windows or macOS.
- Ready-made downloads. For now you build it yourself.

Sharing from the desktop app has been tested between two clients on one machine, not yet across the public internet.

## Development

```sh
cargo fmt --check
cargo test --locked --features lens
```

The tests use local servers and generated data, and need no network. See the [reference](docs/reference.md#source-layout) for how the code is laid out.
