---
title: Architecture
description: How katamaran combines libkrun, direct FUSE hypercalls, FSEvents invalidation, in-process gvproxy, and 2 MiB / 64 KiB memory reclaim.
---

katamaran is designed around one constraint: every extra process boundary, socket hop, and thread handoff between a Linux container and macOS shows up directly in developer workloads with tens of thousands of small files or short network round trips.

## Process layout

On macOS, two processes run for an active VM:

1. `katamaran daemon` owns lifecycle management, configuration, the macOS sleep watcher, the NFS mount lifecycle, and the local control API (`~/.katamaran/run/daemon.sock`).
2. `katamaran-vm` links `libkrun` directly on Apple's Hypervisor.framework (`HVF`) and loads `libgvproxy.dylib` in-process. Separating the VM into its own process keeps Hypervisor entitlements isolated and allows clean VM restarts without dropping the daemon or app connection.

Inside the Linux guest, `kat-init` runs as PID 1 from an uncompressed `initramfs.cpio`, mounts the read-only EROFS system image (`/dev/vda`) under a tmpfs overlay, mounts the four btrfs subvolumes of `data.img` (`/dev/vdb` — `katamaran`, `docker`, `containerd`, and `k3s`), configures networking statically from `kat.net=`, and supervises `containerd`, `dockerd`, `kat-nfs`, LXC machines, and the memory reclaim controller.

## Direct virtio-fs hypercalls and APFS backend

Standard virtio-fs routes every FUSE request through a virtqueue descriptor ring, wakes a host worker thread, and injects a completion interrupt into the guest vCPU. That round trip dominates small metadata operations (`stat`, `open`, `readdir`, `unlink`).

katamaran changes both the transport and the macOS server:

- **Direct hypercalls (`KAT_FS_DIRECT`)**: Small, bounded foreground FUSE requests pass their guest-physical buffer table directly in an ARM SMCCC vendor call. The vCPU thread handles the request inline and returns the reply length without touching virtqueues or injecting an interrupt. Requests that can block (such as iCloud dataless files, FIFOs, network volumes, or oversized I/O) fall back to the asynchronous worker pool, enforced by `SyncPolicy` and macOS `setiopolicy_np` bounded opens.
- **APFS-tuned operations**: Directory listings use macOS `getattrlistbulk(2)`. Plain `FUSE_READDIR` requests only `ATTR_CMN_NAME`, `ATTR_CMN_OBJTYPE`, and `ATTR_CMN_FILEID`, which APFS serves from inline directory records without reading child inodes. Frequently used parent directories hold `O_EVTONLY` pinned descriptors (`PinPool`) so lookups, opens, and unlinks use `*at()` syscalls instead of `/.vol/<dev>/<ino>` volfs path resolution. `OpenTracker` skips `fstatat` on `unlink` and `rmdir` when no open handle can refer to the target.
- **Long caching with FSEvents invalidation**: Shares cache entries, attributes, negative lookups, unchanged file pages (`FOPEN_KEEP_CACHE`), and unchanged directory listings (`FOPEN_CACHE_DIR | FOPEN_KEEP_CACHE`). `katamaran-vm`'s lazy FSEvents stream (`fscache`) sends targeted FUSE node ID invalidations over virtio-vsock to `kat-init` → `/dev/kat_fsnotify` to drop stale guest caches, while `katamaran daemon`'s `fswatch` maintains per-root FSEvents streams for active inotify watches and relays `Msg::FsEvents` over the control channel to `/dev/kat_fsnotify`.
- **Caller ownership (`owner_caller`)**: The host reports a fixed owner so attributes remain cacheable, while the guest FUSE driver substitutes `current_fsuid()` and `current_fsgid()` on `getattr`, checks `access(2)` locally against cached mode bits, and skips no-op `chmod` and `chown` `FUSE_SETATTR` calls.

## In-process networking

`katamaran-vm` loads `libgvproxy.dylib` (gvisor-tap-vsock built with `-buildmode=c-shared`) into the VM process.

- Small outbound guest frames (`<= 4 KiB`) are transmitted inline on the vCPU thread through `kat_gvproxy_tx` without waking a virtio-net worker thread.
- Small inbound frames (`<= 2 KiB`) copy headers and payload into a stack buffer and call `inproc_net_rx` directly without `runtime.Pinner` or slice allocations, while large frames (up to the 65,520-byte MTU) stay zero-copy with partial checksum offload (`VIRTIO_NET_F_GUEST_CSUM`).
- TCP connections in the forwarder register persistent gVisor `waiter.Entry` objects and use 8 MiB macOS socket buffers with copy buffers that start at 64 KiB and grow to 1 MiB for bulk transfers.
- DNS queries go through macOS `dns_sd` with answer caching and in-flight deduplication.
- Inside the Linux guest, `kat-init` disables `bridge-nf-call-iptables` so container-to-container L2 bridge packets bypass IP netfilter hooks, and the guest kernel builds its arm64 vDSO with `--hash-style=both` so both glibc and musl containers resolve `clock_gettime` without syscalls.

## Adaptive idle polling and QoS

Waking a halted vCPU from WFI on Hypervisor.framework costs tens of microseconds of host thread wakeup latency. The guest kernel defines `TIF_POLLING_NRFLAG` on arm64 and polls adaptively before halting (growing up to 200 µs during busy request-response traffic and shrinking to 0 µs when idle), keeping cross-vCPU container traffic fast without burning idle CPU. Active vCPU, network, and filesystem worker threads run at `QOS_CLASS_USER_INTERACTIVE` so macOS keeps them on performance cores under background host load.

## 2 MiB / 64 KiB memory reclaim

On macOS, `madvise(MADV_FREE)` does not immediately remove dirty hypervisor-backed pages from a process's physical footprint. To give memory back to macOS reliably:

1. At boot, `libkrun` maps guest RAM into separate 2 MiB XNU VM map entries (`RECLAIM_BLOCK_SIZE`, reducing `vm_map_entry` count by 32x compared to 64 KiB) by mapping the untouched region once with Tag 1 and overwriting only the odd 2 MiB blocks with Tag 2. Each block gets its own VM object on first fault.
2. In the guest, `kat-init` sets `page_reporting_order = 4` (64 KiB on 4 KiB pages) on the virtio-balloon driver, configures an LZ4-compressed `/dev/zram0` swap device sized to guest RAM (with page discard enabled so freed swap slots release memory immediately), trims idle file and reclaimable slab caches toward a 128 MiB budget through cgroup v2 `memory.reclaim` (`swappiness=0`), and runs `compact_memory` after fragmentation exceeds 64 MiB.
3. When the balloon reports free whole 2 MiB blocks, `libkrun` unmaps them from Hypervisor.framework, replaces them with fresh anonymous `mmap(MAP_FIXED)` blocks (immediately freeing the old VM objects and lowering macOS physical footprint), and maps them back into the guest. Smaller (`64 KiB..2 MiB`) or unaligned reports are unmapped from Stage-2 under the Stage-2 lock, released with `madvise(MADV_FREE)`, and remapped.

## Control API

`katamaran daemon` exposes a JSON-RPC 2.0 control API over `<home>/run/daemon.sock` (implemented in `crates/kat-daemon/src/api.rs`).

- **Framing**: one `\n`-terminated UTF-8 JSON object per line in each direction; incoming requests are capped at `MAX_LINE` (1 MiB). A client can send multiple sequential requests on one connection and receives one matching `id` response in order, **except** after `logs` with `"follow": true`, which dedicates the connection to `logs.data` notifications until closed.
- **Streaming notifications**: `logs` with `"follow": true` streams `logs.data` notifications (no `id`) after its initial response until the client closes the socket. `machine.create` emits `machine.progress` notifications (`{"message": "..."}`), `k8s.start` and `k8s.reset_images` (null or `{}` params) emit zero or more `k8s.progress` notifications (`{"message": "..."}`), and `k8s.reset` emits zero or more `k8s.progress` notifications when the client opts in with `{"progress": true}`.
- **Methods & results**: `status`, `start`, `stop` (`{"wait": bool}`, default `false`), and `restart` return `Status` (`start` returns as soon as the VM is starting — poll `status` until `docker.state` is `ready`; `stop` with `wait: true` returns once the VM has exited). `logs` returns `LogChunk` (`data`, byte `offset` cursor to pass back as `offset` on subsequent polls, and `path`); the server reads at most the most recent 512 KiB of the log, returning up to `lines` trailing lines (default `200`) when `offset` is omitted and ignoring `lines` whenever `offset` is present. `config.get` and `config.set` (`{"values": {...}}`) return `ConfigView`; `stats` returns `StatsResult`; `version` returns `Versions`; `daemon.shutdown` returns `null`, then stops the VM and exits; `machine.list` returns `[Machine]`; `machine.info` (`{"name": "..."}`) and `machine.create` return `Machine`; `machine.start`, `machine.stop`, `machine.delete`, and `machine.default` return `null`; Kubernetes lifecycle methods are exposed under `k8s.*`.
- **Stats**: `guest_cpu_percent` reports the busy share across all guest CPUs (`0`–`100`), while `host_cpu_percent` reports the VM process's CPU time in percent of one Mac core (and can exceed `100`).
- **Errors**: standard JSON-RPC codes plus `FAILED` for understood requests that cannot run in the current state (such as `start` while stopping).

## Packed sparse disk template (`KATSPRS1`)

Because macOS `codesign` hashes every logical byte of a bundled file (including sparse holes), `Katamaran.app` ships the 64 GiB data-disk template packed in a `.sparse` file (`crates/kat-daemon/src/sparse.rs`): an 8-byte `KATSPRS1` magic header, the logical byte size as little-endian `u64`, and a sequence of `(offset: u64 LE, len: u64 LE, payload: [u8; len])` extent records.
