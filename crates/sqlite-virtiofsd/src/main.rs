use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use sqlitefs_core::{chunk::sha256, FsConfig, InodeKind, SqliteFs, SyncMode};
use sqlitefs_fuse::{CachePolicy, FuseServer};

mod metrics_http;
#[cfg(target_os = "linux")]
mod sandbox;
#[cfg(target_os = "linux")]
mod vhost_fs;

#[derive(Parser)]
#[command(
    name = "sqlite-virtiofsd",
    about = "Cloud Hypervisor vhost-user-fs daemon backed by durable content-addressed SQLite"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, ValueEnum)]
enum CacheArg {
    Never,
    Auto,
    Always,
}

impl From<CacheArg> for CachePolicy {
    fn from(value: CacheArg) -> Self {
        match value {
            CacheArg::Never => CachePolicy::Never,
            CacheArg::Auto => CachePolicy::Auto,
            CacheArg::Always => CachePolicy::Always,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum SyncArg {
    Normal,
    Full,
}

impl From<SyncArg> for SyncMode {
    fn from(value: SyncArg) -> Self {
        match value {
            SyncArg::Normal => SyncMode::Normal,
            SyncArg::Full => SyncMode::Full,
        }
    }
}

#[derive(Subcommand)]
enum Command {
    /// Serve the SQLite workspace over vhost-user-fs (Linux / Cloud Hypervisor).
    Serve {
        #[arg(long)]
        db: PathBuf,
        #[arg(long)]
        socket: PathBuf,
        #[arg(long, default_value = "workspace")]
        tag: String,
        #[arg(long, value_enum, default_value = "auto")]
        cache: CacheArg,
        #[arg(long, value_enum, default_value = "normal")]
        sync_mode: SyncArg,
        #[arg(long, default_value_t = 65536)]
        chunk_size: u32,
        #[arg(long, default_value_t = 1)]
        num_request_queues: u32,
        #[arg(long, default_value_t = 1024)]
        queue_size: u16,
        /// Write-back dirty chunk buffer limit in MiB (0 = synchronous write-through).
        #[arg(long, default_value_t = 32)]
        writeback_mb: usize,
        /// Group-commit flush interval in milliseconds (0 = flush only on barrier/full).
        #[arg(long, default_value_t = 15)]
        flush_interval_ms: u64,
        /// Bounded LRU read-chunk RAM cache in MiB (0 = disabled).
        #[arg(long, default_value_t = 64)]
        read_cache_mb: usize,
        /// Number of concurrent SQLite WAL read-only connections.
        #[arg(long, default_value_t = 4)]
        reader_pool: usize,
        /// Accept subsequent VMM connections after disconnect until SIGINT/SIGTERM.
        #[arg(long, default_value_t = false)]
        reconnect: bool,
        /// Restrict daemon filesystem access to DB and socket directories via Linux Landlock.
        #[arg(long, default_value_t = false)]
        sandbox: bool,
        /// Optional HTTP bind address for Prometheus `/metrics` and `/healthz` (e.g. 127.0.0.1:9108).
        #[arg(long)]
        metrics_addr: Option<std::net::SocketAddr>,
    },
    /// Run a local performance benchmark against a SQLite workspace DB.
    Bench {
        #[arg(long)]
        db: PathBuf,
        #[arg(long, default_value_t = 65536)]
        chunk_size: u32,
        #[arg(long, value_enum, default_value = "normal")]
        sync_mode: SyncArg,
        /// Write-back dirty chunk buffer limit in MiB (0 = synchronous write-through).
        #[arg(long, default_value_t = 32)]
        writeback_mb: usize,
        #[arg(long, default_value_t = 15)]
        flush_interval_ms: u64,
        #[arg(long, default_value_t = 64)]
        read_cache_mb: usize,
        #[arg(long, default_value_t = 4)]
        reader_pool: usize,
    },
    /// Initialize a new SQLite workspace database.
    Init {
        #[arg(long)]
        db: PathBuf,
        #[arg(long, default_value_t = 65536)]
        chunk_size: u32,
        #[arg(long, value_enum, default_value = "normal")]
        sync_mode: SyncArg,
    },
    /// List directory entries inside the SQLite workspace.
    Ls {
        #[arg(long)]
        db: PathBuf,
        #[arg(default_value = "/")]
        path: String,
    },
    /// Copy a host file into the SQLite workspace.
    Put {
        #[arg(long)]
        db: PathBuf,
        #[arg(long = "from")]
        host_path: PathBuf,
        #[arg(long = "to")]
        guest_path: String,
    },
    /// Copy a file out of the SQLite workspace onto the host.
    Get {
        #[arg(long)]
        db: PathBuf,
        #[arg(long = "from")]
        guest_path: String,
        #[arg(long = "to")]
        host_path: PathBuf,
    },
    /// Create a directory (including parents) inside the SQLite workspace.
    Mkdir {
        #[arg(long)]
        db: PathBuf,
        path: String,
    },
    /// Remove a file or directory from the SQLite workspace.
    Rm {
        #[arg(long)]
        db: PathBuf,
        path: String,
        #[arg(short, long)]
        recursive: bool,
    },
    /// Recursively import a host directory into the SQLite workspace.
    ImportDir {
        #[arg(long)]
        db: PathBuf,
        #[arg(long = "from")]
        host_dir: PathBuf,
        #[arg(long = "to", default_value = "/")]
        guest_dir: String,
    },
    /// Recursively export a directory from the SQLite workspace to the host.
    ExportDir {
        #[arg(long)]
        db: PathBuf,
        #[arg(long = "from", default_value = "/")]
        guest_dir: String,
        #[arg(long = "to")]
        host_dir: PathBuf,
    },
    /// Manage instant copy-on-write workspace snapshots.
    Snapshot {
        #[arg(long, global = true)]
        db: Option<PathBuf>,
        #[command(subcommand)]
        action: SnapshotCmd,
    },
    /// Print storage and deduplication statistics.
    Stats {
        #[arg(long)]
        db: PathBuf,
    },
    /// Verify SQLite integrity, POSIX metadata/nlink consistency, and SHA-256 chunk refcounts.
    Fsck {
        #[arg(long)]
        db: PathBuf,
    },
    /// Atomically create a compact SQLite backup via VACUUM INTO.
    Backup {
        #[arg(long)]
        db: PathBuf,
        #[arg(long = "to")]
        dest: PathBuf,
    },
    /// Internal chaos-testing worker process (killed with SIGKILL by integration tests).
    #[command(hide = true)]
    ChaosWorker {
        #[arg(long)]
        db: PathBuf,
        #[arg(long)]
        mode: String,
    },
}

#[derive(Subcommand)]
enum SnapshotCmd {
    Create {
        name: String,
        #[arg(long, default_value = "")]
        note: String,
    },
    List,
    Restore {
        name: String,
    },
    Delete {
        name: String,
    },
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    run_cli(cli)
}

fn run_cli(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Serve {
            db,
            socket,
            tag,
            cache,
            sync_mode,
            chunk_size,
            num_request_queues,
            queue_size,
            writeback_mb,
            flush_interval_ms,
            read_cache_mb,
            reader_pool,
            reconnect,
            sandbox,
            metrics_addr,
        } => {
            let cfg = FsConfig {
                chunk_size,
                sync_mode: sync_mode.into(),
                writeback_max_bytes: writeback_mb * 1024 * 1024,
                flush_interval_ms,
                read_cache_bytes: read_cache_mb * 1024 * 1024,
                reader_pool_size: reader_pool,
                external_check_interval_ms: if matches!(cache, CacheArg::Never) { 0 } else { 50 },
                ..Default::default()
            };

            // Ensure parent directories exist BEFORE Landlock locks down filesystem paths.
            if let Some(parent) = db.parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent)
                        .with_context(|| format!("create db parent dir {}", parent.display()))?;
                }
            }
            if let Some(parent) = socket.parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent).with_context(|| {
                        format!("create socket parent dir {}", parent.display())
                    })?;
                }
            }

            // Block SIGINT/SIGTERM BEFORE SqliteFs::open spawns the flusher thread
            // so every thread inherits the mask and sigwait reliably catches them.
            #[cfg(target_os = "linux")]
            let sigset = vhost_fs::block_termination_signals()?;

            // Apply Landlock BEFORE SqliteFs::open so every worker thread inherits the jail.
            #[cfg(target_os = "linux")]
            if sandbox {
                let db_dir = db
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("."))
                    .to_path_buf();
                let sock_dir = socket
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("."))
                    .to_path_buf();
                sandbox::apply_landlock(&[db_dir, sock_dir])?;
            }

            let fs = Arc::new(SqliteFs::open(&db, cfg)?);
            let server = Arc::new(FuseServer::new(fs, cache.into()));

            if let Some(addr) = metrics_addr {
                let bound = metrics_http::spawn_metrics_server(addr, server.clone())?;
                tracing::info!(addr = %bound, "serving Prometheus metrics HTTP endpoint (/metrics, /healthz)");
            }

            #[cfg(target_os = "linux")]
            {
                vhost_fs::run_daemon(
                    server,
                    vhost_fs::DaemonConfig {
                        socket_path: socket,
                        tag,
                        num_request_queues,
                        queue_size,
                        reconnect,
                    },
                    sigset,
                )
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = (
                    server,
                    socket,
                    tag,
                    num_request_queues,
                    queue_size,
                    reconnect,
                    sandbox,
                );
                anyhow::bail!(
                    "vhost-user-fs serving (and Landlock --sandbox) requires Linux (with Cloud Hypervisor). \
                     Cross-compile with: cargo zigbuild --target aarch64-unknown-linux-gnu"
                );
            }
        }
        Command::Bench {
            db,
            chunk_size,
            sync_mode,
            writeback_mb,
            flush_interval_ms,
            read_cache_mb,
            reader_pool,
        } => {
            let cfg = FsConfig {
                chunk_size,
                sync_mode: sync_mode.into(),
                writeback_max_bytes: writeback_mb * 1024 * 1024,
                flush_interval_ms,
                read_cache_bytes: read_cache_mb * 1024 * 1024,
                reader_pool_size: reader_pool,
                ..Default::default()
            };
            run_bench(&db, cfg)
        }
        Command::Init {
            db,
            chunk_size,
            sync_mode,
        } => {
            let cfg = FsConfig {
                chunk_size,
                sync_mode: sync_mode.into(),
                ..Default::default()
            };
            let fs = SqliteFs::open(&db, cfg)?;
            println!(
                "Initialized SQLite workspace at {} (chunk_size={})",
                db.display(),
                fs.chunk_size()
            );
            Ok(())
        }
        Command::Ls { db, path } => {
            let fs = SqliteFs::open(&db, FsConfig::default())?;
            for (name, attr) in fs.list_dir(&path)? {
                let kind_ch = match attr.kind {
                    InodeKind::Dir => 'd',
                    InodeKind::File => '-',
                    InodeKind::Symlink => 'l',
                };
                println!(
                    "{kind_ch}{:04o} {:>10} {:>6} {}",
                    attr.mode & 0o7777,
                    attr.size,
                    attr.ino,
                    name
                );
            }
            Ok(())
        }
        Command::Put {
            db,
            host_path,
            guest_path,
        } => {
            let data = std::fs::read(&host_path)
                .with_context(|| format!("read host file {}", host_path.display()))?;
            let fs = SqliteFs::open(&db, FsConfig::default())?;
            let attr = fs.write_file(&guest_path, &data)?;
            println!("Wrote {} bytes to {} (ino={})", attr.size, guest_path, attr.ino);
            Ok(())
        }
        Command::Get {
            db,
            guest_path,
            host_path,
        } => {
            let fs = SqliteFs::open(&db, FsConfig::default())?;
            let data = fs.read_file(&guest_path)?;
            if let Some(parent) = host_path.parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent)?;
                }
            }
            std::fs::write(&host_path, &data)
                .with_context(|| format!("write host file {}", host_path.display()))?;
            println!("Read {} bytes from {} to {}", data.len(), guest_path, host_path.display());
            Ok(())
        }
        Command::Mkdir { db, path } => {
            let fs = SqliteFs::open(&db, FsConfig::default())?;
            let ino = fs.mkdir_all(&path)?;
            println!("Created directory {path} (ino={ino})");
            Ok(())
        }
        Command::Rm {
            db,
            path,
            recursive,
        } => {
            let fs = SqliteFs::open(&db, FsConfig::default())?;
            fs.remove_path(&path, recursive)?;
            println!("Removed {path}");
            Ok(())
        }
        Command::ImportDir {
            db,
            host_dir,
            guest_dir,
        } => {
            let fs = SqliteFs::open(&db, FsConfig::default())?;
            let count = import_dir_recursive(&fs, &host_dir, &guest_dir)?;
            println!(
                "Imported {count} files from {} to {guest_dir}",
                host_dir.display()
            );
            Ok(())
        }
        Command::ExportDir {
            db,
            guest_dir,
            host_dir,
        } => {
            let fs = SqliteFs::open(&db, FsConfig::default())?;
            let count = export_dir_recursive(&fs, &guest_dir, &host_dir)?;
            println!(
                "Exported {count} files from {guest_dir} to {}",
                host_dir.display()
            );
            Ok(())
        }
        Command::Snapshot { db, action } => {
            let db = db.context("missing required --db <PATH> argument")?;
            let fs = SqliteFs::open(&db, FsConfig::default())?;
            match action {
                SnapshotCmd::Create { name, note } => {
                    let info = fs.snapshot_create(&name, &note)?;
                    println!(
                        "Created snapshot '{}' (at {})",
                        info.name, info.created_at_sec
                    );
                }
                SnapshotCmd::List => {
                    for s in fs.snapshot_list()? {
                        if s.note.is_empty() {
                            println!("{}  {}", s.created_at_sec, s.name);
                        } else {
                            println!("{}  {}  # {}", s.created_at_sec, s.name, s.note);
                        }
                    }
                }
                SnapshotCmd::Restore { name } => {
                    fs.snapshot_restore(&name)?;
                    println!("Restored snapshot '{name}'");
                }
                SnapshotCmd::Delete { name } => {
                    fs.snapshot_delete(&name)?;
                    println!("Deleted snapshot '{name}'");
                }
            }
            Ok(())
        }
        Command::Stats { db } => {
            let fs = SqliteFs::open(&db, FsConfig::default())?;
            let st = fs.storage_stats()?;
            let dedup_ratio = if st.physical_chunk_bytes > 0 {
                st.referenced_chunk_bytes as f64 / st.physical_chunk_bytes as f64
            } else {
                1.0
            };
            println!("chunk_size:             {} bytes", st.chunk_size);
            println!("inodes:                 {} (files={}, dirs={}, symlinks={})", st.inode_count, st.file_count, st.dir_count, st.symlink_count);
            println!("logical_bytes:          {}", st.logical_bytes);
            println!("referenced_chunk_bytes: {}", st.referenced_chunk_bytes);
            println!("unique_chunks:          {}", st.unique_chunks);
            println!("physical_chunk_bytes:   {}", st.physical_chunk_bytes);
            println!("dedup_ratio:            {dedup_ratio:.2}x");
            println!("snapshots:              {}", st.snapshot_count);
            println!("db_file_bytes:          {}", st.db_file_bytes);
            Ok(())
        }
        Command::Fsck { db } => {
            let fs = SqliteFs::open(&db, FsConfig::default())?;
            let report = fs.fsck()?;
            println!(
                "fsck: ok={} sqlite_integrity={} foreign_keys={} inodes={} dentries={} chunks={} snapshots={}",
                report.ok,
                report.sqlite_integrity_ok,
                report.foreign_keys_ok,
                report.inodes_checked,
                report.dentries_checked,
                report.chunks_checked,
                report.snapshots_checked
            );
            if !report.ok {
                for err in &report.errors {
                    eprintln!("ERROR: {err}");
                }
                anyhow::bail!("fsck failed with {} error(s)", report.errors.len());
            }
            println!("FSCK OK");
            Ok(())
        }
        Command::Backup { db, dest } => {
            let fs = SqliteFs::open(&db, FsConfig::default())?;
            fs.backup_to(&dest)?;
            let sz = std::fs::metadata(&dest).map(|m| m.len()).unwrap_or(0);
            println!("Backed up {} -> {} ({} bytes)", db.display(), dest.display(), sz);
            Ok(())
        }
        Command::ChaosWorker { db, mode } => run_chaos_worker(&db, &mode),
    }
}

fn run_chaos_worker(db: &Path, mode: &str) -> Result<()> {
    use std::io::Write as _;

    let cfg = FsConfig {
        chunk_size: 4096,
        writeback_max_bytes: 256 * 1024,
        flush_interval_ms: 5,
        ..Default::default()
    };
    let fs = SqliteFs::open(db, cfg)?;
    let stdout = std::io::stdout();

    match mode {
        "writes" => {
            let mut seq: u64 = 1;
            // Resume sequence past any existing checkpoints on restart.
            while fs.stat_path(&format!("/chk_{seq}.bin")).is_ok() {
                seq += 1;
            }
            loop {
                let mut payload = vec![0u8; 64 * 1024];
                for (i, b) in payload.iter_mut().enumerate() {
                    *b = (seq.wrapping_mul(31).wrapping_add(i as u64) & 0xff) as u8;
                }
                let digest = sha256(&payload);
                let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
                let path = format!("/chk_{seq}.bin");
                fs.write_file(&path, &payload)?;
                fs.syncfs()?;
                {
                    let mut out = stdout.lock();
                    writeln!(out, "CHECKPOINT {seq} {hex}")?;
                    out.flush()?;
                }
                // Dirty write-back storm without fsync so SIGKILL catches mid-flush/mid-tx.
                for j in 0..8u64 {
                    let dirty_path = format!("/dirty_{j}.bin");
                    let buf = vec![((seq + j) & 0xff) as u8; 16 * 1024];
                    fs.write_file(&dirty_path, &buf)?;
                }
                seq += 1;
            }
        }
        "snapshots" => {
            let max_existing = fs
                .snapshot_list()?
                .into_iter()
                .filter_map(|s| s.name.strip_prefix("snap_").and_then(|n| n.parse::<u64>().ok()))
                .max()
                .unwrap_or(0);
            let mut seq: u64 = max_existing + 1;
            loop {
                for j in 0..4u64 {
                    let path = format!("/sfile_{j}.bin");
                    let buf = vec![((seq.wrapping_mul(17) + j) & 0xff) as u8; 16 * 1024];
                    fs.write_file(&path, &buf)?;
                }
                fs.snapshot_create(&format!("snap_{seq}"), "chaos")?;
                if seq > 3 {
                    let _ = fs.snapshot_delete(&format!("snap_{}", seq - 3));
                }
                {
                    let mut out = stdout.lock();
                    writeln!(out, "SNAP_STEP {seq}")?;
                    out.flush()?;
                }
                seq += 1;
            }
        }
        other => anyhow::bail!("unknown chaos-worker mode: {other}"),
    }
}

fn run_bench(db: &Path, cfg: FsConfig) -> Result<()> {
    use std::time::Instant;

    let _ = std::fs::remove_file(db);
    let _ = std::fs::remove_file(db.with_extension("db-wal"));
    let _ = std::fs::remove_file(db.with_extension("db-shm"));

    let wb_mb = cfg.writeback_max_bytes / (1024 * 1024);
    let rc_mb = cfg.read_cache_bytes / (1024 * 1024);
    println!(
        "Benchmarking {} (chunk={}B, writeback={}MiB, read_cache={}MiB, readers={})",
        db.display(),
        cfg.chunk_size,
        wb_mb,
        rc_mb,
        cfg.reader_pool_size
    );

    let fs = Arc::new(SqliteFs::open(db, cfg)?);

    // 1. 16 MiB sequential write in 4 KiB chunks + fsync.
    let total_bytes = 16 * 1024 * 1024usize;
    let block_size = 4096usize;
    let block_count = total_bytes / block_size;
    let mut block = vec![0u8; block_size];
    let (attr, fh) = fs.create(sqlitefs_core::ROOT_INO, b"seq.bin", 0o644, 2, 0, 0, 0)?;

    let t0 = Instant::now();
    for i in 0..block_count {
        let v = (i & 0xff) as u8;
        block.fill(v);
        fs.write(attr.ino, fh, (i * block_size) as u64, &block)?;
    }
    let write_buf_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let t_sync = Instant::now();
    fs.fsync(attr.ino, false)?;
    let sync_ms = t_sync.elapsed().as_secs_f64() * 1000.0;
    let total_write_s = (write_buf_ms + sync_ms) / 1000.0;
    println!(
        "1. 16 MiB seq write (4 KiB ops):  {:.1} MB/s (write={:.1}ms, fsync={:.1}ms)",
        16.0 / total_write_s,
        write_buf_ms,
        sync_ms
    );

    // 2. 16 MiB sequential read (warm cache).
    let t1 = Instant::now();
    let mut off = 0u64;
    while off < total_bytes as u64 {
        let n = fs.read(attr.ino, fh, off, 65536)?.len();
        if n == 0 {
            break;
        }
        off += n as u64;
    }
    let read_s = t1.elapsed().as_secs_f64();
    println!("2. 16 MiB seq read (warm):        {:.1} MB/s ({:.1}ms)", 16.0 / read_s, read_s * 1000.0);
    fs.release(attr.ino, fh)?;

    // 3. 10,000 positive + 10,000 negative lookups.
    let t2 = Instant::now();
    for _ in 0..10_000 {
        let hit = fs.lookup(sqlitefs_core::ROOT_INO, b"seq.bin")?;
        fs.forget(hit.ino, 1);
    }
    let pos_s = t2.elapsed().as_secs_f64();
    let t3 = Instant::now();
    for _ in 0..10_000 {
        let _ = fs.lookup(sqlitefs_core::ROOT_INO, b"does_not_exist.txt");
    }
    let neg_s = t3.elapsed().as_secs_f64();
    println!(
        "3. 10k pos / 10k neg lookups:     {:.0}k/s pos, {:.0}k/s neg",
        10.0 / pos_s,
        10.0 / neg_s
    );

    // 4. 1,000 small-file create/write/unlink cycles.
    let dir = fs.mkdir(sqlitefs_core::ROOT_INO, b"small", 0o755, 0, 0, 0)?;
    let small_data = b"hello benchmark payload!";
    let t4 = Instant::now();
    for i in 0..1000u32 {
        let name = format!("f{i}.txt");
        let (fa, fh) = fs.create(dir.ino, name.as_bytes(), 0o644, 2, 0, 0, 0)?;
        fs.write(fa.ino, fh, 0, small_data)?;
        fs.unlink(dir.ino, name.as_bytes())?;
        fs.release(fa.ino, fh)?;
        fs.forget(fa.ino, 1);
    }
    fs.flush_all()?;
    let small_s = t4.elapsed().as_secs_f64();
    println!(
        "4. 1k small create/write/unlink:  {:.0} ops/s ({:.1}ms)",
        1000.0 / small_s,
        small_s * 1000.0
    );

    // 5. 4-thread parallel read benchmark.
    let t5 = Instant::now();
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let fs = fs.clone();
            let ino = attr.ino;
            std::thread::spawn(move || {
                let mut total = 0usize;
                let mut off = 0u64;
                while off < total_bytes as u64 {
                    let n = fs.read(ino, 0, off, 65536).unwrap().len();
                    if n == 0 {
                        break;
                    }
                    total += n;
                    off += n as u64;
                }
                total
            })
        })
        .collect();
    let mut sum = 0usize;
    for h in handles {
        sum += h.join().unwrap();
    }
    let par_s = t5.elapsed().as_secs_f64();
    println!(
        "5. 4-thread parallel read:        {:.1} MB/s ({:.1}ms, {} MiB total)",
        (sum as f64 / (1024.0 * 1024.0)) / par_s,
        par_s * 1000.0,
        sum / (1024 * 1024)
    );

    // 6. Instant CoW snapshot create + restore latency.
    let t6 = Instant::now();
    fs.snapshot_create("bench-snap", "bench")?;
    let snap_c_ms = t6.elapsed().as_secs_f64() * 1000.0;
    let t7 = Instant::now();
    fs.snapshot_restore("bench-snap")?;
    let snap_r_ms = t7.elapsed().as_secs_f64() * 1000.0;
    println!(
        "6. Snapshot create / restore:     {:.2}ms / {:.2}ms",
        snap_c_ms, snap_r_ms
    );

    drop(fs);
    let _ = std::fs::remove_file(db);
    let _ = std::fs::remove_file(db.with_extension("db-wal"));
    let _ = std::fs::remove_file(db.with_extension("db-shm"));
    Ok(())
}

fn import_dir_recursive(fs: &SqliteFs, host_dir: &Path, guest_dir: &str) -> Result<usize> {
    fs.mkdir_all(guest_dir)?;
    let mut count = 0;
    for entry in std::fs::read_dir(host_dir)
        .with_context(|| format!("read dir {}", host_dir.display()))?
    {
        let entry = entry?;
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        let host_path = entry.path();
        let guest_path = if guest_dir == "/" {
            format!("/{name_str}")
        } else {
            format!("{}/{name_str}", guest_dir.trim_end_matches('/'))
        };
        let ft = entry.file_type()?;
        if ft.is_dir() {
            count += import_dir_recursive(fs, &host_path, &guest_path)?;
        } else if ft.is_file() {
            let data = std::fs::read(&host_path)?;
            fs.write_file(&guest_path, &data)?;
            count += 1;
        }
    }
    Ok(count)
}

fn export_dir_recursive(fs: &SqliteFs, guest_dir: &str, host_dir: &Path) -> Result<usize> {
    std::fs::create_dir_all(host_dir)?;
    let mut count = 0;
    for (name, attr) in fs.list_dir(guest_dir)? {
        let guest_path = if guest_dir == "/" {
            format!("/{name}")
        } else {
            format!("{}/{name}", guest_dir.trim_end_matches('/'))
        };
        let host_path = host_dir.join(&name);
        match attr.kind {
            InodeKind::Dir => {
                count += export_dir_recursive(fs, &guest_path, &host_path)?;
            }
            InodeKind::File => {
                let data = fs.read_file(&guest_path)?;
                std::fs::write(&host_path, &data)?;
                count += 1;
            }
            InodeKind::Symlink => {
                // Skip creating host symlinks outside target directory for safety.
            }
        }
    }
    Ok(count)
}
