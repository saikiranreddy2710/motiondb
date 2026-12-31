//! Atomic, no-overwrite publication of completed WAL files.
use crate::{WalConfig, WalError, WalResult};
use std::{
    fs::{self, File},
    io::{self, Read},
    path::Path,
};

impl WalConfig {
    pub(crate) fn prepare_archive(&self) -> WalResult<()> {
        if let Some(dir) = &self.archive_dir {
            fs::create_dir_all(dir)?;
            if fs::canonicalize(dir)? == fs::canonicalize(&self.dir)? {
                return Err(WalError::config_error(
                    "WAL and archive directories must differ",
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn archived(&self, id: u64) -> WalResult<bool> {
        let Some(dir) = &self.archive_dir else {
            return Ok(false);
        };
        let source = self.segment_path(id);
        dir.join(source.file_name().unwrap())
            .try_exists()
            .map_err(Into::into)
    }

    pub(crate) fn archive(&self, source: &Path) -> WalResult<()> {
        let Some(dir) = &self.archive_dir else {
            return Ok(());
        };
        let dest = dir.join(source.file_name().unwrap());
        if !dest.try_exists()? {
            let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
            let mut input = File::open(source)?;
            io::copy(&mut input, &mut tmp)?;
            tmp.as_file().sync_all()?;
            if let Err(e) = tmp.persist_noclobber(&dest) {
                if e.error.kind() != io::ErrorKind::AlreadyExists {
                    return Err(e.error.into());
                }
            }
        }
        // Also verify existing files on retries and before removing originals.
        let mut a = File::open(source)?;
        let mut b = File::open(&dest)?;
        let mut left = [0; 32768];
        let mut right = [0; 32768];
        let mut same = a.metadata()?.len() == b.metadata()?.len();
        while same {
            let n = a.read(&mut left)?;
            if n == 0 {
                break;
            }
            b.read_exact(&mut right[..n])?;
            same = left[..n] == right[..n];
        }
        if !same {
            return Err(WalError::config_error(format!(
                "conflicting archive: {}",
                dest.display()
            )));
        }
        #[cfg(unix)]
        File::open(dir)?.sync_all()?;
        Ok(())
    }
}
