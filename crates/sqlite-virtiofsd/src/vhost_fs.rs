//! Lock-free, multi-queue Linux `vhost-user-fs` (`virtio-fs`) daemon backend
//! for Cloud Hypervisor and QEMU.

use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use anyhow::{Context, Result};
use sqlitefs_fuse::FuseServer;
use vhost::vhost_user::message::{VhostUserProtocolFeatures, VhostUserVirtioFeatures};
use vhost_user_backend::{VhostUserBackend, VhostUserDaemon, VringRwLock, VringT};
use virtio_bindings::bindings::virtio_config::VIRTIO_F_VERSION_1;
use virtio_bindings::bindings::virtio_ring::VIRTIO_RING_F_EVENT_IDX;
use virtio_queue::QueueOwnedT;
use vm_memory::{GuestAddressSpace, GuestMemoryAtomic, GuestMemoryMmap};
use vmm_sys_util::epoll::EventSet;
use vmm_sys_util::eventfd::{EventFd, EFD_NONBLOCK};

/// VIRTIO-FS device configuration space (`struct virtio_fs_config`).
#[repr(C)]
#[derive(Clone, Copy)]
struct VirtioFsConfig {
    tag: [u8; 36],
    num_request_queues: u32,
}

impl VirtioFsConfig {
    fn new(tag: &str, num_request_queues: u32) -> Result<Self> {
        let bytes = tag.as_bytes();
        if bytes.is_empty() || bytes.len() > 36 {
            anyhow::bail!("virtio-fs tag must be 1..=36 UTF-8 bytes, got {}", bytes.len());
        }
        let mut tag_buf = [0u8; 36];
        tag_buf[..bytes.len()].copy_from_slice(bytes);
        Ok(Self {
            tag: tag_buf,
            num_request_queues: num_request_queues.to_le(),
        })
    }

    fn as_bytes(&self) -> &[u8] {
        unsafe {
            std::slice::from_raw_parts(
                (self as *const Self).cast::<u8>(),
                std::mem::size_of::<Self>(),
            )
        }
    }
}

pub struct DaemonConfig {
    pub socket_path: std::path::PathBuf,
    pub tag: String,
    pub num_request_queues: u32,
    pub queue_size: u16,
    pub reconnect: bool,
}

struct BackendInner {
    server: Arc<FuseServer>,
    config: VirtioFsConfig,
    num_request_queues: u32,
    queue_size: u16,
    event_idx: AtomicBool,
    mem: RwLock<Option<GuestMemoryAtomic<GuestMemoryMmap>>>,
    exit_events: Vec<EventFd>,
}

#[derive(Clone)]
struct SqliteVhostFsBackend(Arc<BackendInner>);

impl SqliteVhostFsBackend {
    fn new(server: Arc<FuseServer>, cfg: &DaemonConfig) -> Result<Self> {
        if cfg.num_request_queues == 0 {
            anyhow::bail!("num_request_queues must be >= 1");
        }
        if !cfg.queue_size.is_power_of_two() || cfg.queue_size == 0 {
            anyhow::bail!("queue_size must be a non-zero power of two");
        }
        let config = VirtioFsConfig::new(&cfg.tag, cfg.num_request_queues)?;
        let total_queues = 1 + cfg.num_request_queues as usize;
        let mut exit_events = Vec::with_capacity(total_queues);
        for _ in 0..total_queues {
            exit_events.push(
                EventFd::new(EFD_NONBLOCK).context("create vhost-user exit eventfd")?,
            );
        }
        Ok(Self(Arc::new(BackendInner {
            server,
            config,
            num_request_queues: cfg.num_request_queues,
            queue_size: cfg.queue_size,
            event_idx: AtomicBool::new(false),
            mem: RwLock::new(None),
            exit_events,
        })))
    }

    fn process_queue(
        &self,
        vring: &VringRwLock,
        atomic_mem: &GuestMemoryAtomic<GuestMemoryMmap>,
        event_idx: bool,
    ) {
        let mut vring_state = vring.get_mut();
        let mem_guard = atomic_mem.memory();
        let mem = &*mem_guard;

        let iter = match vring_state.get_queue_mut().iter(mem) {
            Ok(it) => it,
            Err(e) => {
                tracing::error!(error = ?e, "failed to iterate virtqueue");
                return;
            }
        };

        let mut completions: Vec<(u16, u32)> = Vec::new();
        for desc_chain in iter {
            let head = desc_chain.head_index();
            let mut reader = match desc_chain.clone().reader(mem) {
                Ok(r) => r,
                Err(e) => {
                    tracing::warn!(head, error = ?e, "invalid readable descriptor chain");
                    completions.push((head, 0));
                    continue;
                }
            };
            let mut writer = match desc_chain.writer(mem) {
                Ok(w) => w,
                Err(e) => {
                    tracing::warn!(head, error = ?e, "invalid writable descriptor chain");
                    completions.push((head, 0));
                    continue;
                }
            };

            let written = match self.0.server.handle_message(&mut reader, &mut writer) {
                Ok(n) => n,
                Err(e) => {
                    tracing::error!(head, error = %e, "fuse message handling failed");
                    writer.bytes_written()
                }
            };

            tracing::trace!(head, written, "processed fuse descriptor chain");
            completions.push((head, written as u32));
        }

        let mut used_any = false;
        for (head, len) in completions {
            if let Err(e) = vring_state.add_used(head, len) {
                tracing::error!(head, error = ?e, "failed to add used descriptor");
            } else {
                used_any = true;
            }
        }

        if used_any {
            let notify = !event_idx || vring_state.needs_notification().unwrap_or(true);
            if notify {
                if let Err(e) = vring_state.signal_used_queue() {
                    tracing::error!(error = %e, "failed to signal used queue");
                }
            }
        }
    }
}

impl VhostUserBackend for SqliteVhostFsBackend {
    type Bitmap = ();
    type Vring = VringRwLock;

    fn num_queues(&self) -> usize {
        // Queue 0 = hiprio queue, queues 1..=num_request_queues = request queues.
        1 + self.0.num_request_queues as usize
    }

    fn max_queue_size(&self) -> usize {
        self.0.queue_size as usize
    }

    fn features(&self) -> u64 {
        (1u64 << VIRTIO_F_VERSION_1)
            | (1u64 << VIRTIO_RING_F_EVENT_IDX)
            | VhostUserVirtioFeatures::PROTOCOL_FEATURES.bits()
    }

    fn protocol_features(&self) -> VhostUserProtocolFeatures {
        VhostUserProtocolFeatures::MQ
            | VhostUserProtocolFeatures::REPLY_ACK
            | VhostUserProtocolFeatures::CONFIGURE_MEM_SLOTS
            | VhostUserProtocolFeatures::RESET_DEVICE
    }

    fn set_event_idx(&self, enabled: bool) {
        self.0.event_idx.store(enabled, Ordering::Release);
    }

    fn get_config(&self, offset: u32, size: u32) -> Vec<u8> {
        let bytes = self.0.config.as_bytes();
        let start = (offset as usize).min(bytes.len());
        let end = start.saturating_add(size as usize).min(bytes.len());
        bytes[start..end].to_vec()
    }

    fn update_memory(&self, mem: GuestMemoryAtomic<GuestMemoryMmap>) -> io::Result<()> {
        *self
            .0
            .mem
            .write()
            .map_err(|_| io::Error::other("memory rwlock poisoned"))? = Some(mem);
        Ok(())
    }

    fn queues_per_thread(&self) -> Vec<u64> {
        // Dedicate one epoll worker thread per queue so hiprio and request queues run in parallel.
        (0..self.num_queues()).map(|i| 1u64 << i).collect()
    }

    fn exit_event(&self, thread_index: usize) -> Option<EventFd> {
        self.0.exit_events.get(thread_index)?.try_clone().ok()
    }

    fn handle_event(
        &self,
        device_event: u16,
        evset: EventSet,
        vrings: &[VringRwLock],
        _thread_id: usize,
    ) -> io::Result<()> {
        if evset != EventSet::IN {
            return Err(io::Error::other(format!("unexpected epoll event: {evset:?}")));
        }

        let atomic_mem = {
            let guard = self
                .0
                .mem
                .read()
                .map_err(|_| io::Error::other("memory rwlock poisoned"))?;
            let Some(ref m) = *guard else {
                return Ok(());
            };
            m.clone()
        };

        let Some(vring) = vrings.get(device_event as usize) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid queue index {device_event}"),
            ));
        };

        let event_idx = self.0.event_idx.load(Ordering::Acquire);
        if event_idx {
            loop {
                vring
                    .disable_notification()
                    .map_err(|e| io::Error::other(format!("disable_notification: {e:?}")))?;
                self.process_queue(vring, &atomic_mem, true);
                let more = vring
                    .enable_notification()
                    .map_err(|e| io::Error::other(format!("enable_notification: {e:?}")))?;
                if !more {
                    break;
                }
            }
        } else {
            self.process_queue(vring, &atomic_mem, false);
        }

        Ok(())
    }
}

pub fn block_termination_signals() -> Result<libc::sigset_t> {
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        if libc::sigemptyset(&mut set) != 0 {
            anyhow::bail!("sigemptyset failed");
        }
        if libc::sigaddset(&mut set, libc::SIGINT) != 0
            || libc::sigaddset(&mut set, libc::SIGTERM) != 0
        {
            anyhow::bail!("sigaddset failed");
        }
        let rc = libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
        if rc != 0 {
            anyhow::bail!("pthread_sigmask failed: {rc}");
        }
        Ok(set)
    }
}

pub fn run_daemon(server: Arc<FuseServer>, cfg: DaemonConfig, sigset: libc::sigset_t) -> Result<()> {
    let active_exit_events: Arc<Mutex<Vec<EventFd>>> = Arc::new(Mutex::new(Vec::new()));
    let shutdown_flag = Arc::new(AtomicBool::new(false));

    {
        let server_sig = server.clone();
        let sock_sig = cfg.socket_path.clone();
        let events_sig = active_exit_events.clone();
        let stop_sig = shutdown_flag.clone();
        std::thread::Builder::new()
            .name("signal-watcher".to_string())
            .spawn(move || {
                let mut sig: libc::c_int = 0;
                let rc = unsafe { libc::sigwait(&sigset, &mut sig) };
                if rc == 0 {
                    stop_sig.store(true, Ordering::Release);
                    tracing::info!(signal = sig, "received termination signal; flushing and exiting");
                    if let Err(e) = server_sig.fs().syncfs() {
                        tracing::error!(error = %e, "failed to syncfs on signal shutdown");
                    } else {
                        tracing::info!("synced SQLite workspace cleanly on signal shutdown");
                    }
                    if let Ok(evs) = events_sig.lock() {
                        for ev in evs.iter() {
                            let _ = ev.write(1);
                        }
                    }
                    remove_socket_quiet(&sock_sig);
                    std::process::exit(0);
                }
            })
            .context("spawn signal watcher thread")?;
    }

    loop {
        if shutdown_flag.load(Ordering::Acquire) {
            remove_socket_quiet(&cfg.socket_path);
            return Ok(());
        }

        if cfg.socket_path.exists() {
            std::fs::remove_file(&cfg.socket_path)
                .with_context(|| format!("remove stale socket {}", cfg.socket_path.display()))?;
        }

        let backend = SqliteVhostFsBackend::new(server.clone(), &cfg)?;
        let exit_events: Vec<EventFd> = backend
            .0
            .exit_events
            .iter()
            .filter_map(|e| e.try_clone().ok())
            .collect();
        if let Ok(mut slot) = active_exit_events.lock() {
            *slot = exit_events;
        }

        let mem = GuestMemoryAtomic::new(GuestMemoryMmap::new());
        let mut daemon = VhostUserDaemon::new("sqlite-virtiofsd".to_string(), backend, mem)
            .map_err(|e| anyhow::anyhow!("create vhost-user daemon: {e}"))?;

        tracing::info!(
            socket = %cfg.socket_path.display(),
            tag = %cfg.tag,
            num_request_queues = cfg.num_request_queues,
            queue_size = cfg.queue_size,
            reconnect = cfg.reconnect,
            "serving lock-free multi-queue vhost-user-fs daemon"
        );

        let res = daemon
            .serve(&cfg.socket_path)
            .map_err(|e| anyhow::anyhow!("vhost-user daemon error: {e}"));

        if let Err(e) = server.fs().syncfs() {
            tracing::error!(error = %e, "failed to syncfs write-back cache on disconnect/shutdown");
        } else {
            tracing::info!("flushed and synced write-back cache cleanly");
        }

        if !cfg.reconnect || shutdown_flag.load(Ordering::Acquire) {
            remove_socket_quiet(&cfg.socket_path);
            return res;
        }

        if let Err(ref e) = res {
            tracing::warn!(error = %e, "VMM connection closed; resetting session and awaiting reconnect");
        } else {
            tracing::info!("VMM disconnected cleanly; resetting session and awaiting reconnect");
        }
        if let Err(e) = server.fs().reset_session() {
            tracing::error!(error = %e, "failed to reset session before reconnect");
        }
    }
}

fn remove_socket_quiet(path: &Path) {
    let _ = std::fs::remove_file(path);
}
