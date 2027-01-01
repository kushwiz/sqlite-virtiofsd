# sqlite-virtiofs

A **Cloud Hypervisor `vhost-user-fs` (`virtio-fs`)** daemon written in Rust that uses **SQLite** as the durable, content-addressed source of truth for disposable Linux microVM workspaces.

> **Why Cloud Hypervisor instead of stock Firecracker?**  
> Stock Firecracker does not implement `virtio-fs` or `vhost-user-fs` (only `vhost-user-blk` and `virtio-vsock`). Cloud Hypervisor natively supports `vhost-user-fs` over shared guest memory, giving you fast file-level POSIX semantics without a guest userspace FUSE daemon hop.

## Workspace Layout

| Crate | Purpose |
| :--- | :--- |
| `crates/sqlitefs-core` | Cross-platform durable POSIX filesystem on SQLite (WAL mode) with SHA-256 content-addressed refcounted chunks, metadata cache, crash orphan GC, and instant copy-on-write snapshots. |
| `crates/sqlitefs-fuse` | Pure-Rust, transport-agnostic Linux FUSE 7.31 ABI structs and `FuseServer` dispatcher (`CachePolicy::Never \| Auto \| Always`). |
| `crates/sqlite-virtiofsd` | CLI for managing SQLite workspaces + Linux `vhost-user-fs` daemon (`vhost-user-backend`) for Cloud Hypervisor and QEMU. |

## Build & Cross-Compile

### Run Tests (macOS or Linux)
```bash
cargo test --workspace
```

### Cross-Compile the Linux Daemon (from macOS with `cargo-zigbuild`)
```bash
cargo zigbuild --release --target aarch64-unknown-linux-gnu
```
The Linux binary will be at `target/aarch64-unknown-linux-gnu/release/sqlite-virtiofsd`.

## Usage with Cloud Hypervisor

1. **Initialize and populate a workspace on the host:**
   ```bash
   sqlite-virtiofsd init --db /tmp/workspace.db --chunk-size 65536
   sqlite-virtiofsd import-dir --db /tmp/workspace.db --from ./my-project --to /
   sqlite-virtiofsd snapshot create --db /tmp/workspace.db base --note "clean checkout"
   ```

2. **Start the `vhost-user-fs` daemon (on Linux):**
   ```bash
   sqlite-virtiofsd serve \
     --db /tmp/workspace.db \
     --socket /tmp/sqlite-virtiofs.sock \
     --tag workspace \
     --cache auto \
     --sync-mode normal \
     --num-request-queues 2 \
     --queue-size 1024 \
     --writeback-mb 32 \
     --flush-interval-ms 15 \
     --read-cache-mb 64 \
     --reader-pool 4 \
     --reconnect \
     --sandbox \
     --metrics-addr 127.0.0.1:9108
   ```

3. **Launch Cloud Hypervisor with shared memory:**
   ```bash
   cloud-hypervisor \
     --cpus boot=2 \
     --memory size=1G,shared=on \
     --kernel /path/to/vmlinux \
     --cmdline "console=hvc0 root=/dev/vda1 rw" \
     --disk path=/path/to/rootfs.img \
     --fs tag=workspace,socket=/tmp/sqlite-virtiofs.sock,num_queues=1,queue_size=1024
   ```

4. **Mount inside the guest microVM:**
   ```bash
   mkdir -p /workspace
   mount -t virtiofs workspace /workspace
   ```

## Instant CoW Snapshots (AI Agent Checkpoints)

Snapshots copy **zero file data** — they only clone metadata rows inside one SQLite transaction and bump SHA-256 chunk refcounts (`~0.54 ms` create / `~0.98 ms` restore). This makes the workspace well suited for:

- **AI agent checkpoints & rollback:** Take a sub-millisecond snapshot before risky steps (package installs, refactors, migrations, destructive commands) and roll the entire workspace back in `~1 ms` if the agent goes off track.
- **Fast task & eval resets:** Snapshot a golden `base` state once (repo checkout + pre-installed dependencies), then reset between runs in `~1 ms` instead of re-cloning or rebuilding VM disk images.
- **Zero host-filesystem dependencies & full portability:** No ZFS, Btrfs, LVM thin-provisioning, or QCOW2 chains required. All snapshots live inside the single SQLite `.db` file and travel automatically with `backup` or Litestream replication.

```bash
sqlite-virtiofsd snapshot create --db /tmp/workspace.db before-refactor --note "pre-agent edit"
sqlite-virtiofsd snapshot list --db /tmp/workspace.db
sqlite-virtiofsd snapshot restore --db /tmp/workspace.db before-refactor
```

## Caching & Durability Modes

| Flag | Behavior | Best For |
| :--- | :--- | :--- |
| `--cache never` | `FOPEN_DIRECT_IO`, `timeout=0`, no writeback cache | Host and guest reading/writing concurrently |
| `--cache auto` (default) | 1s metadata timeout, coherent page cache | General-purpose agent workspaces |
| `--cache always` | 3600s metadata timeout, `FUSE_WRITEBACK_CACHE`, `FOPEN_KEEP_CACHE` | Maximum throughput for single-VM exclusive workspaces |
| `--sync-mode normal` (default) | SQLite `WAL` + `synchronous=NORMAL` (flushed on `fsync`) | Fast writes with crash-safe transactions |
| `--sync-mode full` | SQLite `WAL` + `synchronous=FULL` | Strict per-commit durability |

## Host CLI Commands

- `init --db <DB> [--chunk-size 65536] [--sync-mode normal|full]`
- `ls --db <DB> [PATH]`
- `put --db <DB> --from <HOST_FILE> --to <GUEST_PATH>`
- `get --db <DB> --from <GUEST_PATH> --to <HOST_FILE>`
- `mkdir --db <DB> <PATH>`
- `rm --db <DB> [-r] <PATH>`
- `import-dir --db <DB> --from <HOST_DIR> [--to /]`
- `export-dir --db <DB> [--from /] --to <HOST_DIR>`
- `snapshot create|list|restore|delete --db <DB> ...`
- `stats --db <DB>`
- `fsck --db <DB>` (verifies `PRAGMA integrity_check`, `foreign_key_check`, inode/dentry reachability, exact `nlink` counts, SHA-256 bitrot checks, and chunk refcounts across live + snapshot extents)
- `backup --db <DB> --to <DEST>` (creates an atomic, compact SQLite snapshot via `VACUUM INTO`)
- `bench --db <DB> [--writeback-mb 32] [--read-cache-mb 64] [--reader-pool 4]`

## Performance Architecture

- **Write-back dirty chunk buffer + group-commit flusher:** Coalesces partial writes in RAM (eliminating 4 KiB read-modify-write amplification), computes SHA-256 hashes outside locks, and commits batches in a single SQLite WAL transaction. Short-lived temp files unlinked before flush never touch disk.
- **Concurrent SQLite WAL reader pool:** Dedicated read-only connections serve parallel reads and metadata queries while a single writer connection handles mutations and flushes.
- **Content-addressed LRU read cache + positive/negative dentry cache:** Hot chunks are cached in RAM by SHA-256 hash (deduplicated across files and snapshots), and `ENOENT` misses are cached to eliminate lookup storms.
- **Lock-free multi-queue `VhostUserBackend`:** Each virtqueue (`hiprio` + `num_request_queues`) runs on its own dedicated epoll worker thread with thread-local FUSE request buffer reuse and `VIRTIO_RING_F_EVENT_IDX` + `needs_notification()` interrupt coalescing.
- **Instant CoW `copy_file_range` (`FUSE_COPY_FILE_RANGE`):** Aligned chunk spans duplicate `file_extents` rows and bump chunk refcounts with zero data copy (with overlap-safe memmove semantics for same-file copies).

## Operational Features

- **`--reconnect`:** Keeps `sqlite-virtiofsd` running across VMM disconnects/reboots; flushes, syncs, clears handles, and GCs orphaned `nlink = 0` inodes before accepting the next VMM connection until `SIGINT`/`SIGTERM`.
- **`--sandbox` (Linux):** Applies a pure-`libc` Landlock ABI v1 ruleset + `PR_SET_NO_NEW_PRIVS` before spawning worker threads, restricting the daemon strictly to the database and socket directories.
- **`--metrics-addr <HOST:PORT>`:** Exposes a zero-dependency HTTP endpoint serving Prometheus metrics at `/metrics` (`sqlitefs_ops_total`, `sqlitefs_bytes_*`, `sqlitefs_bytes_cow_copied_total`, cache hit/miss counters, flush/fsync durations, `sqlitefs_dirty_bytes`, `sqlitefs_fuse_requests_total`, `sqlitefs_fuse_errors_total`) and liveness at `/healthz`.
- **Continuous Replication with Litestream:** Because the workspace is a standard SQLite WAL database, you can stream incremental backups to S3/R2/GCS alongside the running daemon:
  ```bash
  litestream replicate /tmp/workspace.db s3://my-bucket/workspaces/ws-1
  ```
  For point-in-time local backups without external tools, use `sqlite-virtiofsd backup --db /tmp/workspace.db --to /tmp/workspace-bak.db`.

## Conformance & Chaos Verification

- **Local test suite (`cargo test --workspace --offline`):** **37/37 passed** (17 core engine tests, 10 `pjdfstest`-style POSIX conformance tests asserting `fsck` after every test, 1 ABI size test, 5 FUSE wire protocol tests, 1 HTTP metrics endpoint test, and 3 CLI/chaos tests including 5× consecutive `SIGKILL` rounds mid-write storm and 5× mid-snapshot storm).
- **Live Linux 7.0.0 `virtiofs.ko` verification (QEMU TCG in `fc-vm`, 2 request queues):**
  - *Note:* Stock Cloud Hypervisor / QEMU KVM stalls on ARM64 nested GICv3 ITS MSI-X on Apple M3 (confirmed identically with official `virtiofsd 1.13.2`), so live kernel verification runs against the same Linux `7.0.0-48-generic` `virtiofs.ko` driver under QEMU TCG.
  - **POSIX C syscall suite + Landlock `--sandbox` + `--metrics-addr`:** `ALL_POSIX_SYSCALL_TESTS_PASSED` (`GUEST_RC=0`, `sqlitefs_ops_copy_file_range_total 2`, `sqlitefs_bytes_cow_copied_total 262144`, `sqlitefs_fuse_requests_total 1957`, `FSCK OK`).
  - **Multi-boot `--reconnect` + Landlock `--sandbox` + `backup`:** Data persisted across two separate VM boots on one daemon process, clean `SIGTERM` exit (`0`) with socket removed, `FSCK OK` on both live and backup DBs.
  - **Live `kill -9` daemon chaos mid-VM-write:** Killed `sqlite-virtiofsd` with `SIGKILL` during active `dd` write storm; post-crash `fsck` reported `FSCK OK` (34 chunks) with exact SHA-256 match on `/committed.bin`.

## Benchmarks

### Storage Engine Progression (`sqlite-virtiofsd bench`, Apple M3 release build)

| Workload | v1 (wt, 0 LRU, 1 rdr) | v0.2 perf (pre-8-fix) | v0.2 + unthrottled `data_version` | v0.2 final (`45a5c3c`) | Native APFS (Python) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| 16 MiB seq write (4 KiB + fsync) | `22.2 MB/s` | `300.5 MB/s` | `271.7 MB/s` | **`320.8 MB/s`** | `832.3 MB/s` |
| 16 MiB seq read (warm) | `5.9 GB/s` | `32.2 GB/s` | `16.1 GB/s` | **`34.9 GB/s`** | `14.2 GB/s` |
| 10k pos / 10k neg lookups | `7.1M/s / 15.8M/s` | `7.4M/s / 16.3M/s` | `789k/s / 831k/s` | **`7.1M/s / 15.5M/s`** | `409k/s / 589k/s` |
| 1k small create/write/unlink | `6,277 ops/s` | `5,934 ops/s` | `7,227 ops/s` | **`7,644 ops/s`** | `11,510 ops/s` |
| 4-thread parallel read (64 MiB) | `7.4 GB/s` | `33.0 GB/s` | `13.9 GB/s` | **`43.3 GB/s`** | `8.7 GB/s` |
| Snapshot create / restore | `0.63 / 2.37 ms` | `1.58 / 1.26 ms` | `0.62 / 1.12 ms` | **`0.54 / 0.98 ms`** | — |

### Live Linux 7.0.0 `virtiofs.ko` Head-to-Head (QEMU TCG in `fc-vm`, 10 ms `/proc/uptime` resolution)

| Workload | Official `virtiofsd 1.13.2` (`--cache=auto`) | `sqlite-virtiofsd` (`--cache auto`, 2q) | `sqlite-virtiofsd` (`--cache always`, 2q) |
| :--- | :---: | :---: | :---: |
| W1: 8 MiB seq write (4 KiB + sync) | `0.89s` | `1.60s` | `1.08s` |
| W2: 8 MiB seq read (64 KiB) | `0.13s` | `0.11s` | `0.15s` |
| W3: 200 small files (`echo`/`stat`/`rm` + sync) | `4.42s` | `4.29s` | `4.28s` |
| W4: 2 MiB random + dup `cp` + sync | `0.09s` | `0.11s` | `0.08s` |
| Total VM runtime (boot → poweroff) | `7.30s` | `7.98s` | `7.32s` |
| Physical disk (12.58 MB logical) | `12.58 MB` | `2.16 MB` (`2.38 MB` DB, **`5.82x`** dedup) | `2.16 MB` (`2.38 MB` DB, **`5.82x`** dedup) |
