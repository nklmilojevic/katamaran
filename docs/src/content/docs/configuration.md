---
title: Configuration reference
description: Settings in ~/.katamaran/config.toml and environment variables recognized by katamaran.
---

katamaran stores daemon and VM settings in `~/.katamaran/config.toml` (or `$KATAMARAN_HOME/config.toml` when `KATAMARAN_HOME` is set). The daemon reads `config.toml` every time the VM starts.

## File format

```toml
# katamaran settings; applied at the next VM start.
cpus = 14
memory_mib = 16384
mount = true
launch_at_login = true
pause_on_sleep = false
auto_forward = true
amd64 = "auto"
kubernetes = false
```

Edit settings with `kat config set` or the **Settings** window in the app, then run `kat restart` (changes to `launch_at_login` and `kubernetes` apply immediately; changes to `k8s_version`, `k8s_disable`, and `k8s_args` apply on the next Kubernetes start).

Some settings, such as `nofile`, `ksm`, and `sysctls`, are not in the app's Settings window. Change them with the CLI or by editing `config.toml`:

```sh
kat config set ksm=true
kat config set nofile=65536
kat config set sysctls="fs.inotify.max_user_instances=16384,vm.max_map_count=524288"
kat restart
```

`nofile` is only written to `config.toml` when it differs from the default, `disk_gib` is only written when explicitly set, `ksm` is only written when `true`, and `[sysctls]` is only written when non-empty. Before downgrading to a katamaran version without `nofile`, `disk_gib`, `ksm`, or `sysctls`, remove those lines/sections from `config.toml` (or clear `ksm` with `kat config set ksm=false` and `sysctls` with `kat config set sysctls=""`), since older versions reject unknown keys (removing `disk_gib` leaves `~/.katamaran/data/data.img` intact).

## Settings keys

| Key | Type | Default | Valid values |
|---|---|---|---|
| `cpus` | integer | All host cores | `1` to the number of host CPU cores |
| `memory_mib` | integer | Half of host RAM, clamped to `2048` to `16384` | `1024` to `(host RAM - 2048)` MiB. `kat config set` also accepts `memory=8G` or `memory=4096M`. |
| `disk_gib` | integer | `64` | `64` to `16384` GiB (16 TiB), checked on `config.toml` load. `kat config set` also accepts `disk=500G` or `disk=1T`. Growing only: `kat config set` and the app reject a target smaller than the current `data.img`; a lower in-range value edited directly in `config.toml` is accepted on load and leaves the larger `data.img` unchanged at startup. Omitted from `config.toml` unless explicitly set; remove any `disk_gib` line before downgrading to an older release without touching `data.img`. |
| `mount` | boolean | `true` | `true`, `false`, `on`, `off`, `yes`, `no`, `1`, `0` |
| `mount_path` | string (optional) | `~/Katamaran` (unset) | Any absolute path, or empty string to reset to default |
| `launch_at_login` | boolean | `true` | Boolean |
| `pause_on_sleep` | boolean | `false` | Boolean. Freezes vCPUs and adjusts virtual timer offsets across macOS sleep. |
| `auto_forward` | boolean | `true` | Boolean. Forwards unpublished container TCP ports to the configured `forward_addresses` on macOS. |
| `forward_addresses` | list of IPv4 addresses | `["127.0.0.1"]` | Non-empty list of distinct IPv4 host addresses for forwarded TCP ports. This replaces the default list: include `127.0.0.1` explicitly to keep it, and assign aliases to `lo0` before forwarding starts. `kat config set` accepts addresses separated by commas or whitespace (`forward_addresses=127.0.0.1,172.16.1.200`); an empty value restores the default. Only written to `config.toml` when non-default; before rolling back to an older katamaran release without this key, reset it with `kat config set forward_addresses=""` — or remove the `forward_addresses` line from `config.toml` — because older releases reject unknown keys. See [Listen on lo0 aliases](/networking/#listen-on-lo0-aliases). |
| `amd64` | string | `"auto"` | `"auto"`, `"rosetta"`, `"qemu"`, or `"off"` |
| `kubernetes` | boolean | `false` | Boolean. Enables the optional single-node Kubernetes (`k3s`) cluster; applies immediately when the VM is running. |
| `k8s_version` | string (optional) | Pinned build (unset) | A supported k3s release tag, `v1.31` or newer (for example `"v1.32.5+k3s1"`). To reset to the pinned build, remove the key from `config.toml` or run `kat config set k8s_version=default` (or `kat config set k8s_version=`). Applies at the next Kubernetes start. Before rolling back to an older katamaran release without `k8s_version`: (1) if you ran a custom k3s release, stop Kubernetes and disable auto-start (`kat k8s stop`, setting `kubernetes = false`) so the older daemon does not automatically start its pinned k3s build against the retained datastore; (2) clear the key with `kat config set k8s_version=default`, or, if you already rolled back, remove the `k8s_version` line (and set `kubernetes = false` if you have a custom k3s datastore) in `config.toml`, because older releases reject unknown keys and cannot start the VM until `k8s_version` is removed; (3) compare the retained datastore's k3s version against the destination katamaran release's pinned k3s before enabling Kubernetes again: use a supported sequential minor-upgrade path, restore a matching backup, or run `kat k8s reset` rather than skipping minors or downgrading in place. When upgrading an existing cluster from an older release (or after resetting and recreating a cluster on an older release), katamaran accepts it automatically when `server/db/state.db` shows it was last run by `v1.37.2+k3s1` (the only build older releases pinned); otherwise, follow [Migrating an unmarked cluster from an older katamaran release](/kubernetes/#migrating-an-unmarked-cluster-from-an-older-katamaran-release). See [Choose the k3s version](/kubernetes/#choose-the-k3s-version) for sequential minor upgrades, backup/restore, and reset options. |
| `k8s_disable` | string array | `[]` | Bundled `k3s` components to disable (for example `["traefik"]`, or `kat config set k8s_disable=traefik,servicelb`). Passed as `--disable=<name>` on `k3s` start. Syntactically valid arrays edited directly in `config.toml` remain loadable so an invalid entry does not block VM boot, and are validated when Kubernetes starts (malformed TOML or wrong field types are still rejected on load). Omitted from `config.toml` when empty; before rolling back to an older katamaran release without this key, clear it with `kat config set k8s_disable=""` (or remove the `k8s_disable` line from `config.toml`), because older releases reject unknown keys and cannot start the VM until it is removed. |
| `k8s_args` | string array | `[]` | Extra CLI arguments appended to `k3s server` (in `kat config set`, space-separated with shell-style quoting; empty string clears). Applies on `k3s` start. Syntactically valid arrays edited directly in `config.toml` remain loadable so an invalid entry does not block VM boot, and are validated when Kubernetes starts (malformed TOML or wrong field types are still rejected on load). Omitted from `config.toml` when empty; before rolling back to an older katamaran release without this key, clear it with `kat config set k8s_args=""` (or remove the `k8s_args` line from `config.toml`), because older releases reject unknown keys and cannot start the VM until it is removed. |
| `ksm` | boolean | `false` | Boolean. Enables Linux Kernel Samepage Merging (`CONFIG_KSM`) inside the guest VM by setting `sleep_millisecs = 200` and `run = 1` under `/sys/kernel/mm/ksm`, and calling `prctl(PR_SET_MEMORY_MERGE, 1)` when spawning `containerd`, `dockerd`, `k3s`, and LXC machines (`lxc-start`) so anonymous container and pod pages merge automatically without requiring `madvise`. Requires a VM restart (`kat restart`). Omitted from `config.toml` when `false`; before downgrading to an older katamaran release without `ksm`, set `kat config set ksm=false` or remove the `ksm` line from `config.toml`. |
| `nofile` | integer | `1048576` | `1024` to `1073741824`. Open-files limit (`RLIMIT_NOFILE`, soft and hard) set at guest boot, like `LimitNOFILE` in Docker Desktop. containerd, dockerd, and containers and pods inherit it unless they set their own (for example `docker run --ulimit nofile=...`). |
| `sysctls` | table (`[sysctls]`) | `{}` | Persistent guest kernel sysctls applied at boot before `containerd`, `dockerd`, `k3s`, or Linux machines start. At every boot, katamaran already raises `fs.inotify.max_user_instances` to at least `8192`, `fs.inotify.max_user_watches` to at least `1048576`, and `vm.max_map_count` to at least `262144` unless overridden here. Use dotted keys in `[sysctls]` (for example `"vm.max_map_count" = "524288"` or `vm.max_map_count = 524288`) or comma-separated `key=value` pairs with `kat config set sysctls="fs.inotify.max_user_instances=16384,net.ipv4.ip_local_port_range=1024 65535"` (escape literal commas in values as `\,`; pass `sysctls=""` to clear). Up to 32 entries (at most 1024 encoded bytes on the guest kernel command line). Omitted from `config.toml` when empty; before rolling back to an older katamaran release without this key, clear it with `kat config set sysctls=""` or remove the `[sysctls]` section from `config.toml`. |

`memory_mib` is an upper ceiling, not a fixed allocation. macOS allocates pages on demand as the guest touches them, and katamaran returns freed 2 MiB / 64 KiB blocks back to macOS.

`disk_gib` is also a sparse ceiling on APFS, not a pre-allocated file. Raising it extends `~/.katamaran/data/data.img` before the next VM start and expands the guest btrfs filesystem automatically at boot. Existing data is preserved, and unused space continues to be returned to macOS via `discard=async` and periodic `FITRIM`. Shrinking an existing `data.img` is not supported: `kat config set` and the app reject targets below the current image size, while a lower in-range value written manually to `config.toml` leaves the larger image unchanged at startup.

## State directory layout

All host state lives under `~/.katamaran` (or `$KATAMARAN_HOME`):

| Path | Contents |
|---|---|
| `config.toml` | Saved configuration |
| `k3s-config.yaml` | Optional user `k3s` configuration file (a [YAML subset](/kubernetes/#use-a-k3s-config-file-katamarank3s-configyaml)) validated and synced, normalized, to `/var/lib/katamaran/k3s/config.yaml` (mode `0600`, passed via `K3S_CONFIG_FILE`) when Kubernetes starts |
| `data/data.img` | Sparse btrfs disk image for Docker, containerd, and LXC machines |
| `run/docker.sock` | Docker Engine Unix socket relayed from the guest |
| `run/daemon.sock` | Control socket used by the CLI and macOS app |
| `run/k8s.sock` | Kubernetes control socket relayed to the guest |
| `run/k8s-api.sock` | Kubernetes API server socket relayed from the guest |
| `run/k8s-proxy.sock` | Plain-HTTP Kubernetes API socket relayed to the guest `kubectl proxy` (used by the macOS app) |
| `run/vm-exec.sock` | Root shell and exec socket relayed to the Linux VM (`kat vm shell` / `kat vm exec`) |
| `run/kubeconfig.yaml` | Generated kubeconfig for the single-node Kubernetes cluster |
| `run/vm.json` | Generated VM launch configuration passed to `katamaran-vm` |
| `cache/k3s/` | Cached and SHA-256 verified `k3s-arm64` binaries downloaded on first Kubernetes start, one directory per version |
| `logs/` | Logs for `daemon`, `console`, `vm`, and `gvproxy` |
| `ssh/` | Managed SSH host key, `known_hosts`, and `config` file |

## Environment variables

| Variable | Effect |
|---|---|
| `KATAMARAN_HOME` | Overrides the state directory (default `~/.katamaran`). Isolates a separate VM instance, Docker socket, and data disk. |
| `KATAMARAN_MOUNT` | Overrides the macOS NFS mount path when `mount_path` is unset. |
| `KATAMARAN_LABEL_SUFFIX` | Default `--suffix` value for `kat setup` and `kat uninstall`. |
| `KATAMARAN_BUILD_CONTEXT` | Docker context used by `cargo xtask kernel`, `rootfs`, and `disk`. |
| `KATAMARAN_FS_CACHE` | Set to `0` to disable long virtio-fs metadata caching and FSEvents invalidation. |
| `KATAMARAN_FS_DIRECT` | Set to `0` to disable `KAT_FS_DIRECT` hypercalls and route all FUSE requests over virtqueues. |
| `KATAMARAN_FS_BULK` | Set to `0` to fall back from `getattrlistbulk` to `readdir` and `lstat`. |
| `KATAMARAN_FS_PINS` | Set to `0` to disable pinned `O_EVTONLY` directory file descriptors. |
| `KATAMARAN_FS_TIMEOUT` | Override virtio-fs entry and attribute cache timeout in seconds. |
| `KATAMARAN_FS_NEGATIVE` | Override virtio-fs negative lookup cache timeout in seconds. |
| `KATAMARAN_BALLOON_MODE` | Set free-page reporting mode (`replace` default, `default`, or `off`). |
