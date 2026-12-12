//! Images on the shared clipboard, kept by the BLAKE3 hash of their bytes.
//!
//! The hub keeps a [`Store::hub`] of every image a machine copies, sent as
//! soon as it is copied, since the server is where they are pasted. Every
//! other machine hears of an image by its header alone, and fetches its bytes
//! only when something there pastes it, into its [`Store::cache`], which also
//! keeps what the machine copied itself. A hash names the same bytes
//! everywhere, so an image already held is never sent again.
//!
//! Each is a directory of files named by hash, which drops the least
//! recently used once over its cap.

use std::fs;
use std::io;
use std::os::unix::fs::DirBuilderExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result};

use crate::config;
use crate::link::MAX_MESSAGE;
use crate::protocol::{Hash, hex};

/// The largest image shared: what one link message carries, less room for
/// the message around it.
pub const MAX_IMAGE: usize = MAX_MESSAGE - 4096;
/// The hub's store, on disk, so an image copied again after the hub has
/// restarted still does not cross.
const HUB_CAP: u64 = 256 << 20;
/// Each machine's cache, in memory, so it costs little and is gone at
/// logout.
const CACHE_CAP: u64 = 64 << 20;
/// How old a file still being written aside ([`Store::put`]) must be before
/// it is taken for one a crash left: far longer than writing the largest
/// image takes, so one being written now is never removed.
const STALE_TEMP: Duration = Duration::from_secs(10 * 60);

/// The hash that names `bytes`.
pub fn hash(bytes: &[u8]) -> Hash {
    *blake3::hash(bytes).as_bytes()
}

pub struct Store {
    dir: PathBuf,
    cap: u64,
}

impl Store {
    /// The hub's store: `images` in tether's cache directory, on disk rather
    /// than in the runtime directory, whose memory 256 MB would take most
    /// of on a small server.
    pub fn hub() -> Result<Store> {
        Store::open(config::cache_dir()?.join("images"), HUB_CAP)
    }

    /// This machine's cache: `tether-images` in the runtime directory, so
    /// the images it holds, often screenshots, never reach the disk and go
    /// at logout.
    pub fn cache() -> Result<Store> {
        Store::open(config::runtime_dir()?.join("tether-images"), CACHE_CAP)
    }

    fn open(dir: PathBuf, cap: u64) -> Result<Store> {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&dir)
            .with_context(|| format!("could not create {}", dir.display()))?;
        Ok(Store { dir, cap })
    }

    fn path(&self, hash: &Hash) -> PathBuf {
        self.dir.join(hex(hash))
    }

    /// Whether the image is here, marking it as just used, since it is
    /// about to be: a held image is never the first dropped.
    pub fn has(&self, hash: &Hash) -> bool {
        let path = self.path(hash);
        let here = path.is_file();
        if here {
            touch(&path);
        }
        here
    }

    /// The image's bytes, marked as just used.
    pub fn get(&self, hash: &Hash) -> Option<Vec<u8>> {
        let path = self.path(hash);
        let bytes = fs::read(&path).ok()?;
        touch(&path);
        Some(bytes)
    }

    /// Keeps `bytes` as the image `hash` names, which the caller has
    /// checked, then drops the least recently used until under the cap,
    /// never this one.
    pub fn put(&self, hash: &Hash, bytes: &[u8]) -> io::Result<()> {
        let path = self.path(hash);
        if path.is_file() {
            touch(&path);
            return Ok(());
        }
        // Written aside and moved into place, so a reader never sees half an
        // image, and two writers of one image never mix.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let tmp = self.dir.join(format!(
            ".{}.{}.{}",
            hex(hash),
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        fs::write(&tmp, bytes)
            .and_then(|()| fs::rename(&tmp, &path))
            .inspect_err(|_| {
                let _ = fs::remove_file(&tmp);
            })?;
        self.prune(&path);
        Ok(())
    }

    fn prune(&self, keep: &PathBuf) {
        let Ok(entries) = fs::read_dir(&self.dir) else {
            return;
        };
        let mut files: Vec<(SystemTime, u64, PathBuf)> = Vec::new();
        for entry in entries.flatten() {
            let Ok(meta) = entry.metadata() else { continue };
            let Ok(modified) = meta.modified() else {
                continue;
            };
            if entry.file_name().to_string_lossy().starts_with('.') {
                // Written aside by a process that died before moving it into
                // place, which would otherwise take room past the cap for
                // good.
                if modified.elapsed().is_ok_and(|age| age > STALE_TEMP) {
                    let _ = fs::remove_file(entry.path());
                }
                continue;
            }
            files.push((modified, meta.len(), entry.path()));
        }
        let mut total: u64 = files.iter().map(|(_, len, _)| len).sum();
        files.sort();
        for (_, len, path) in files {
            if total <= self.cap {
                break;
            }
            if path != *keep && fs::remove_file(&path).is_ok() {
                total -= len;
            }
        }
    }
}

/// Marks a file as just used, which is what keeps it from being dropped.
/// Failing costs only the order it is dropped in.
fn touch(path: &PathBuf) {
    if let Ok(file) = fs::File::options().write(true).open(path) {
        let _ = file.set_modified(SystemTime::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A store in a directory of its own, removed when dropped, even when
    /// the test fails.
    struct Temp(Store);

    impl std::ops::Deref for Temp {
        type Target = Store;
        fn deref(&self) -> &Store {
            &self.0
        }
    }

    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0.dir);
        }
    }

    fn store(test: &str, cap: u64) -> Temp {
        let dir = std::env::temp_dir().join(format!("tether-{test}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        Temp(Store::open(dir, cap).unwrap())
    }

    #[test]
    fn over_its_cap_a_store_drops_the_least_recently_used() {
        let store = store("images-cap", 25);
        let images: Vec<Vec<u8>> = (0..3u8).map(|i| vec![i; 10]).collect();
        for image in &images[..2] {
            store.put(&hash(image), image).unwrap();
            // Apart in time, as file times may be coarse.
            std::thread::sleep(Duration::from_millis(20));
        }
        // The first is used again, so the second is now the oldest.
        assert_eq!(store.get(&hash(&images[0])).as_ref(), Some(&images[0]));
        std::thread::sleep(Duration::from_millis(20));
        store.put(&hash(&images[2]), &images[2]).unwrap();

        assert!(store.has(&hash(&images[0])));
        assert!(!store.has(&hash(&images[1])), "the oldest was kept");
        assert!(store.has(&hash(&images[2])));
    }

    #[test]
    fn a_file_a_crash_left_half_written_is_removed_but_one_being_written_is_not() {
        let store = store("images-crash", 1 << 20);
        let left = store.dir.join(".abc.123.0");
        let writing = store.dir.join(".def.456.0");
        fs::write(&left, b"half an image").unwrap();
        fs::write(&writing, b"half an image").unwrap();
        let an_hour_ago = SystemTime::now() - Duration::from_secs(3600);
        fs::File::options()
            .write(true)
            .open(&left)
            .unwrap()
            .set_modified(an_hour_ago)
            .unwrap();

        let image = b"an image";
        store.put(&hash(image), image).unwrap();
        assert!(!left.exists(), "the file a crash left is still there");
        assert!(writing.exists(), "a file being written was removed");
    }

    #[test]
    fn an_image_over_the_whole_cap_is_still_kept_until_the_next() {
        let store = store("images-large", 5);
        let large = vec![7u8; 10];
        store.put(&hash(&large), &large).unwrap();
        assert_eq!(store.get(&hash(&large)).as_ref(), Some(&large));
        let next = vec![8u8; 3];
        store.put(&hash(&next), &next).unwrap();
        assert!(!store.has(&hash(&large)), "the large image was kept");
        assert!(store.has(&hash(&next)));
    }
}
