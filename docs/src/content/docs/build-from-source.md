---
title: Build from source
description: Build the Rust binaries, gvproxy, Linux kernel, Alpine rootfs, btrfs data disk, macOS app bundle, and DMG installer.
---

Every build task runs through `cargo xtask`. Host binaries build directly on macOS, while guest images (kernel, rootfs, and data disk) build reproducibly inside Linux Docker containers.

## Prerequisites

- macOS 15 or later on Apple silicon
- Rust via `rustup` (`rust-toolchain.toml` pins the Rust toolchain and the `aarch64-unknown-linux-musl` target)
- Go (required for `gvproxy` and `libgvproxy.dylib` with cgo)
- Xcode command-line tools (for Swift, `codesign`, and cgo)
- A running Docker engine (for building the Linux kernel, rootfs, and data disk)

## Build host binaries and initramfs

Compile `kat-init` for `aarch64-unknown-linux-musl`, pack `guest/out/initramfs.cpio`, build `gvproxy` and `libgvproxy.dylib` from `vendor/patches/gvproxy/`, compile `katamaran` and `katamaran-vm` in release mode, and ad-hoc sign `katamaran-vm` with the Hypervisor entitlement:

```sh
cargo xtask build
```

To build only `gvproxy` and `libgvproxy.dylib`:

```sh
cargo xtask gvproxy
```

To build only `guest/out/initramfs.cpio`:

```sh
cargo xtask initramfs
```

## Build guest images

Build the Linux kernel (`guest/out/Image`), the read-only Alpine EROFS rootfs (`guest/out/rootfs.erofs`), and the sparse btrfs data disk template (`guest/out/data.img`):

```sh
cargo xtask kernel
cargo xtask rootfs
cargo xtask disk
```

Each task uses the active Docker context by default. Set `KATAMARAN_BUILD_CONTEXT` to target a different Docker context:

```sh
KATAMARAN_BUILD_CONTEXT=desktop-linux cargo xtask kernel
```

`cargo xtask kernel` validates every entry in `guest/kernel/katamaran.config`, applies `guest/kernel/patches/*.patch`, builds `Image`, and gates the build on Moby's `check-config.sh`.

## Build the macOS app and DMG

Build `target/Katamaran.app` (Swift AppKit binary, generated `.icns` icon, `katamaran`, `katamaran-vm`, `libgvproxy.dylib`, and guest images, ad-hoc signed):

```sh
cargo xtask app
```

`cargo xtask app` builds `kat-term` first for `aarch64-apple-darwin` in release mode, because `app/Package.swift` looks for the Rust static library in `target/aarch64-apple-darwin/release` relative to the repository root by default. To invoke SwiftPM directly (for example, running tests against a debug Rust build), build `kat-term` first and override the search path with `KAT_TERM_LIB_DIR`:

```sh
cargo build --locked -p kat-term && KAT_TERM_LIB_DIR="$PWD/target/debug" swift test --package-path app
```

Build a distributable disk image at `target/dist/Katamaran-<version>.dmg`:

```sh
cargo xtask dmg
```

Run a headless smoke check of the built app against a test daemon:

```sh
cargo xtask app-smoke
```

## Run an isolated development VM

To boot your local build without touching `~/.katamaran` or `~/Katamaran`, set `KATAMARAN_HOME` and `--mount`:

```sh
KATAMARAN_HOME=~/.katamaran-dev ./target/release/katamaran run --cpus 4 --memory-mib 4096 --mount ~/Katamaran-dev
```

If you launch an isolated development daemon with Kubernetes enabled alongside an installed Katamaran instance, also set `KATAMARAN_ISOLATED_DNS=1` in the test daemon process's environment. Without it, the Kubernetes DNS responder reads `/etc/resolver/k8s.kat.local` and attempts to bind the installed resolver port; with `KATAMARAN_ISOLATED_DNS=1`, it ignores `/etc/resolver/k8s.kat.local` and binds an ephemeral loopback port (`127.0.0.1:0`) instead.

## Format and test

Format only the katamaran workspace crates (do not run `cargo fmt --all`, which would reformat `vendor/libkrun`):

```sh
cargo xtask fmt
```

Run fast host unit tests:

```sh
cargo test --lib -p kat-proto -p kat-vmm -p kat-daemon -p xtask
```

The port forwarding tests send payloads through both the standalone `gvproxy` binary and the default in-process `libgvproxy.dylib` with a `lo0` alias on regular and privileged ports. Without an alias, or without `target/release/gvproxy` and `target/release/libgvproxy.dylib`, they only test `127.0.0.1` or skip. CI runs them in strict mode, where a missing alias, a missing `gvproxy`/`libgvproxy.dylib`, or no non-loopback IPv4 address (used to check that LAN peers are rejected) fails the run:

```sh
cargo xtask gvproxy
sudo ifconfig lo0 alias 172.16.254.200
KATAMARAN_TEST_LO0_ALIAS=172.16.254.200 KATAMARAN_REQUIRE_LO0_ALIAS=1 \
  KATAMARAN_REQUIRE_GVPROXY=1 cargo test --locked -p kat-daemon -p kat-vmm
sudo ifconfig lo0 -alias 172.16.254.200
```

Run the full VM integration test suite (boots real VMs; requires `docker` and `kubectl` on `PATH`, plus internet access). `cargo xtask kernel` records the inputs it built from in `guest/out/Image.stamp`; `test-vm` refuses to start when that stamp is missing or no longer matches the kernel patches and config (for example an `Image` built before the quick ACK patch), so run `cargo xtask kernel` first in that case:

```sh
cargo xtask test-vm
```

VM integration test requirements and environment overrides:

- **Case-insensitive checkout volume (`fscache`)**: the `fscache` mixed-case invalidation probe requires the host checkout volume (under `target/`) to be case-insensitive, because the guest must first find `README` under the spelling `readme` before the test deletes `README`.
- **Filesystem test overrides (`fscore`)**: `KAT_TEST_IMAGE` selects the container image (default `debian:trixie`; requires GNU coreutils), `KAT_TEST_IMAGE_CONTEXT` selects the Docker context used to source test images (default: the current Docker context; also read by `fscache` and `nfs`), and `KAT_TEST_VM_BIN` passes an alternate `katamaran-vm` binary via `--vm-bin`.
- **Network throughput test size (`netperf`)**: `KAT_NETPERF_GIB` sets the checksum-verified download size in GiB (default `10`). The concurrent background transfers and other transfers remain unchanged:

  ```sh
  KAT_NETPERF_GIB=1 cargo xtask test-vm
  ```

- **NFS mount path (`nfs`)**: the NFS integration tests mount at `~/Katamaran-nfs-dev` by default. Set `KATAMARAN_TEST_MOUNT` to override the mount path, and always point it at a dedicated test directory rather than your normal `~/Katamaran` mount because the tests create and delete files through the mount.

To verify `kat-init`'s SQLite version detector against a real `k3s` data directory (including one whose node record lives only in an uncheckpointed `state.db-wal`), point `KAT_REAL_K3S_DATA` at a stopped, stable copy of the data directory (keeping `state.db-wal` alongside `state.db`, since the test asserts the directory snapshot is unchanged) and run the ignored test on Linux with `/usr/bin/sqlite3` installed:

```sh
KAT_REAL_K3S_DATA=/path/to/k3s-data-copy KAT_REAL_K3S_VERSION=v1.37.2+k3s1 \
  cargo test -p kat-init -- --ignored detects_version_from_real_k3s_datastore
```

To test the `kat-nfs` server directly against macOS's NFSv3 client without booting a VM, create a private temporary directory for the Unix socket and start the `serve` example in one terminal (it runs in the foreground and exports Docker-style `<volumes-dir>/<name>/_data` directories under `<mount>/docker/volumes/<name>`):

```sh
SOCK_DIR="$(mktemp -d)"
cargo run -p kat-nfs --example serve -- /path/to/volumes "$SOCK_DIR/kat-nfs.sock"
```

Then mount the Unix socket with `ticotsord` from a second terminal (using the same `SOCK_DIR`):

```sh
mount_nfs -o "vers=3,proto=ticotsord,port=$SOCK_DIR/kat-nfs.sock,mountport=$SOCK_DIR/kat-nfs.sock" '<>:/' /path/to/mount
```

## App automation flags

The macOS app (`Katamaran.app/Contents/MacOS/KatamaranApp`) supports headless and automation flags used by `cargo xtask app-smoke` and screenshot scripts:

- `--smoke-test`: waits for the first daemon `status` response, verifies the status-bar symbols and menu state, steps through every main-window section pane (requiring every section to render when `docker.state` is `ready`, or only `logs` when Docker is not ready), and exits `0` if all checks pass, `2` if a UI check fails, or `1` on the headless timeout (25 s).
- `--snapshot menu|settings|main|logs <png>`: open that UI, capture it with `screencapture -l <window>`, and exit (`0` on success, `3` if capture fails, `1` on timeout). Accepts `--appearance light|dark`, `--pane general|resources|kubernetes` (settings), `--delay <seconds>` (main/logs, default `2.5`), and `--section <name>`, `--select <container or project>`, `--tab info|stats|logs|terminal|files` (main).
- `--steps "<steps>"` with `--snapshot main <png>`: fakes the daemon status locally (pointing Docker requests at an externally served `--fake-docker <socket>`), runs comma-separated steps (waiting `0.1 s` after `shot:` and `1.2 s` after other steps, plus `1.0 s` before the final capture), and captures the window at each `shot:<png>`. Supported steps: `section:<name>`, `docker:up|waiting|starting|stopping|stopped|none`, `select:<name>`, `list:<width>`, `sidebar`, `size:<w>x<h>`, `shot:<png>`.
- `--background`: launch without opening the main window (used at login).
- `--terminal-input <text>`: type into a container shell `0.8 s` after it starts (`\r`, `\n`, `\t`, and `\e` escapes are decoded); replayed whenever a container terminal session starts in that app run.
- `--terminal-latency <n>`: type `n` keys into the container terminal and print summary latency statistics (`min`, `median`, `p95`, and `max` in ms).

## Repository layout

| Path | Description |
|---|---|
| `crates/kat-daemon` | `katamaran` CLI and background daemon |
| `crates/kat-vmm` | `katamaran-vm` process wrapping libkrun, in-process gvproxy, and FSEvents cache invalidation |
| `crates/kat-init` | Guest PID 1 supervising containerd, dockerd, NFS, LXC machines, and memory reclaim |
| `crates/kat-nfs` | In-guest NFSv3 server exporting Linux files to macOS |
| `crates/kat-proto` | Wire protocol shared between host and guest |
| `crates/kat-term` | Terminal library wrapping `libghostty-vt` for the macOS app |
| `app` | Swift and AppKit macOS app and icon generator |
| `xtask` | Workspace build commands (`cargo xtask ...`) |
| `guest` | Build scripts, kernel config, and kernel patches |
| `vendor/libkrun` | Patched libkrun tree (patch series in `vendor/patches`) |
| `vendor/patches/gvproxy` | Patch series applied to `gvisor-tap-vsock` |
| `docs` | Astro and Starlight documentation website |
| `bench` | Benchmark tool and saved comparison results |
| `scripts` | Standalone filesystem and network probe scripts |
