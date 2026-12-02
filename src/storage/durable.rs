//! Flushing table files to disk, so that a write the client was told about
//! survives a power failure or an operating-system crash, not only a crash
//! of the process.
//!
//! A file is durable once its contents and the directory entry that names it
//! are both flushed.

use std::collections::HashSet;
use std::ffi::OsString;
use std::fs::{DirEntry, File};
use std::io;
use std::path::Path;

use datafusion::common::exec_datafusion_err;
use datafusion::error::Result;

/// The names of the entries of `dir`.
pub fn names(dir: &Path) -> io::Result<HashSet<OsString>> {
    std::fs::read_dir(dir)?
        .map(|entry| Ok(entry?.file_name()))
        .collect()
}

/// Flushes the files of `dir`, except those `skip` picks out, and then the
/// directory itself.
pub fn sync_files(dir: &Path, skip: impl Fn(&DirEntry) -> io::Result<bool>) -> io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        // A file that is gone by now was another writer's temporary file,
        // renamed since it was listed; that writer flushes it itself.
        let vanished = |error: &io::Error| error.kind() == io::ErrorKind::NotFound;
        let flushed = (|| {
            if entry.file_type()?.is_file() && !skip(&entry)? {
                File::open(entry.path())?.sync_all()?;
            }
            Ok(())
        })();
        match flushed {
            Err(error) if !vanished(&error) => return Err(error),
            _ => {}
        }
    }
    sync_dir(dir)
}

/// Flushes a directory's list of entries.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    // Directories cannot be opened for this everywhere; where they cannot,
    // the file system keeps its own counsel.
    if cfg!(unix) {
        File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// Whether a file has another name as well: one carried over from an
/// earlier generation by hard link, which was flushed when it was written.
pub fn is_carried_over(entry: &DirEntry) -> io::Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(entry.metadata()?.nlink() > 1)
    }
    #[cfg(not(unix))]
    {
        let _ = entry;
        Ok(false)
    }
}

/// Runs blocking file-system work off the async runtime's threads.
pub async fn blocking(work: impl FnOnce() -> io::Result<()> + Send + 'static) -> Result<()> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| exec_datafusion_err!("flushing files to disk: {error}"))?
        .map_err(|error| exec_datafusion_err!("flushing files to disk: {error}"))
}
