//! Pure-`libc` Linux Landlock ABI v1 filesystem sandboxing (zero extra crates).
//! Restricts the daemon process (and all threads spawned afterwards) to ONLY the
//! database directory and socket directory.

use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

// Architecture-independent Linux Landlock syscall numbers (x86_64 and aarch64).
const SYS_LANDLOCK_CREATE_RULESET: libc::c_long = 444;
const SYS_LANDLOCK_ADD_RULE: libc::c_long = 445;
const SYS_LANDLOCK_RESTRICT_SELF: libc::c_long = 446;

const LANDLOCK_RULE_PATH_BENEATH: libc::c_uint = 1;
const LANDLOCK_ACCESS_FS_ALL_V1: u64 = 0x1FFF;

#[repr(C)]
struct LandlockRulesetAttr {
    handled_access_fs: u64,
}

#[repr(C, packed)]
struct LandlockPathBeneathAttr {
    allowed_access: u64,
    parent_fd: i32,
}

pub fn apply_landlock(allowed_dirs: &[PathBuf]) -> Result<()> {
    // Deduplicate canonicalized directory paths.
    let mut unique_dirs: Vec<PathBuf> = Vec::new();
    for dir in allowed_dirs {
        let p = if dir.as_os_str().is_empty() {
            Path::new(".").to_path_buf()
        } else {
            dir.clone()
        };
        let canon = std::fs::canonicalize(&p)
            .with_context(|| format!("canonicalize sandbox dir {}", p.display()))?;
        if !unique_dirs.contains(&canon) {
            unique_dirs.push(canon);
        }
    }

    if unique_dirs.is_empty() {
        anyhow::bail!("landlock sandbox requires at least one allowed directory");
    }

    // Required before landlock_restrict_self.
    let rc = unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) };
    if rc != 0 {
        let err = std::io::Error::last_os_error();
        anyhow::bail!("prctl(PR_SET_NO_NEW_PRIVS) failed: {err}");
    }

    let attr = LandlockRulesetAttr {
        handled_access_fs: LANDLOCK_ACCESS_FS_ALL_V1,
    };
    let ruleset_fd = unsafe {
        libc::syscall(
            SYS_LANDLOCK_CREATE_RULESET,
            &attr as *const LandlockRulesetAttr,
            std::mem::size_of::<LandlockRulesetAttr>(),
            0u32,
        )
    } as libc::c_int;
    if ruleset_fd < 0 {
        let err = std::io::Error::last_os_error();
        anyhow::bail!("landlock_create_ruleset failed (kernel Landlock required): {err}");
    }

    let apply_res = (|| -> Result<()> {
        for dir in &unique_dirs {
            let c_path = CString::new(dir.as_os_str().as_bytes())
                .with_context(|| format!("invalid NUL in sandbox dir {}", dir.display()))?;
            let dir_fd = unsafe { libc::open(c_path.as_ptr(), libc::O_PATH | libc::O_CLOEXEC) };
            if dir_fd < 0 {
                let err = std::io::Error::last_os_error();
                anyhow::bail!("open sandbox dir {} failed: {err}", dir.display());
            }

            let rule = LandlockPathBeneathAttr {
                allowed_access: LANDLOCK_ACCESS_FS_ALL_V1,
                parent_fd: dir_fd,
            };
            let add_rc = unsafe {
                libc::syscall(
                    SYS_LANDLOCK_ADD_RULE,
                    ruleset_fd,
                    LANDLOCK_RULE_PATH_BENEATH,
                    &rule as *const LandlockPathBeneathAttr,
                    0u32,
                )
            };
            let add_err = std::io::Error::last_os_error();
            unsafe {
                libc::close(dir_fd);
            }
            if add_rc < 0 {
                anyhow::bail!(
                    "landlock_add_rule for {} failed: {add_err}",
                    dir.display()
                );
            }
        }

        let restrict_rc = unsafe { libc::syscall(SYS_LANDLOCK_RESTRICT_SELF, ruleset_fd, 0u32) };
        if restrict_rc < 0 {
            let err = std::io::Error::last_os_error();
            anyhow::bail!("landlock_restrict_self failed: {err}");
        }
        Ok(())
    })();

    unsafe {
        libc::close(ruleset_fd);
    }
    apply_res?;

    tracing::info!(
        allowed_dirs = ?unique_dirs,
        "enabled Landlock ABI v1 filesystem sandbox"
    );
    Ok(())
}
