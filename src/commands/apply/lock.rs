use anyhow::{Context, Result, bail};
use std::fs::{self, File, TryLockError};
use std::path::{Path, PathBuf};

/// Keeps a second `pgmt apply` from working on the same project at once.
///
/// The operating system holds the lock, for as long as the process keeps the
/// file open. A file left behind by an apply that was killed is not locked.
pub struct ApplyLock {
    path: PathBuf,
    _file: File,
}

impl ApplyLock {
    pub fn acquire(root_dir: &Path) -> Result<Self> {
        let path = root_dir.join(".pgmt_apply.lock");
        let file = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .with_context(|| format!("Failed to open lock file: {}", path.display()))?;
        match file.try_lock() {
            Ok(()) => Ok(Self { path, _file: file }),
            Err(TryLockError::WouldBlock) => {
                bail!("Another pgmt apply operation is currently running in this project.")
            }
            Err(TryLockError::Error(e)) => {
                Err(e).with_context(|| format!("Failed to lock {}", path.display()))
            }
        }
    }
}

impl Drop for ApplyLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, SystemTime};

    #[test]
    fn a_lock_holds_however_long_the_apply_runs() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let lock = ApplyLock::acquire(dir.path())?;
        let day_ago = SystemTime::now() - Duration::from_secs(24 * 60 * 60);
        lock._file.set_modified(day_ago)?;
        assert!(ApplyLock::acquire(dir.path()).is_err());

        drop(lock);
        ApplyLock::acquire(dir.path())?;
        Ok(())
    }

    #[test]
    fn a_file_left_behind_does_not_lock() -> Result<()> {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join(".pgmt_apply.lock"), "")?;
        ApplyLock::acquire(dir.path())?;
        Ok(())
    }
}
