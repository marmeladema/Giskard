//! One walk of one workspace directory: how much disk it uses, and which directories explain that
//! (plan §3.3 and §3.4).
//!
//! Blocking and synchronous on purpose. A walk can take minutes on a cold cache, so the monitor runs
//! it on a dedicated OS thread, never on an async worker or the shared blocking pool.

use std::collections::HashSet;
use std::ffi::{CStr, CString, OsStr};
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags, Stat};
use rustix::io::Errno;

const MIB: u64 = 1024 * 1024;

/// A directory is listed when at least this much of it is not explained by listed subdirectories.
pub const LARGE_DIR_MIN: u64 = 512 * MIB;
/// How many large directories a measurement keeps.
pub const LARGE_DIR_LIMIT: usize = 10;
/// How long [`DutyPacer`] lets the walker work before making it rest as long again: a 50 % duty
/// cycle.
pub const PACING_SLICE: Duration = Duration::from_millis(100);
/// Within one directory, the pacer and the cancellation flag are consulted every this many
/// entries, so a single huge flat directory is paced and cancellable too.
const ENTRIES_PER_PAUSE: u64 = 1024;

/// The large-directory rule's parameters. Production uses [`WalkLimits::default`]; tests shrink
/// the threshold so a few hundred KiB of files exercise it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WalkLimits {
    pub(crate) large_dir_min: u64,
    pub(crate) large_dir_limit: usize,
}

impl Default for WalkLimits {
    fn default() -> Self {
        Self {
            large_dir_min: LARGE_DIR_MIN,
            large_dir_limit: LARGE_DIR_LIMIT,
        }
    }
}

/// A directory that explains part of a measurement. `path` is relative to the walked directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LargeDir {
    pub path: PathBuf,
    pub bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Measurement {
    /// Disk usage, `du` style: allocated blocks of every entry, directories included.
    pub bytes: u64,
    /// Entries examined, the root included. What a walk costs is proportional to this.
    pub entries: u64,
    /// Directories that could not be read, or whose entries could not all be examined; the root
    /// counts when some of its entries could be. Non-zero means `bytes` is a lower bound.
    pub unreadable_dirs: u64,
    /// Largest first, ties by path.
    pub large_dirs: Vec<LargeDir>,
    /// Time spent working, excluding the pacer's rests: what the next walk of a cache this warm
    /// will cost, which the schedule's intervals scale with.
    pub duration: Duration,
}

#[derive(Debug)]
pub enum WalkError {
    /// The walked directory itself is missing, not a directory, or unreadable. Problems below it
    /// are not errors; they are counted in [`Measurement::unreadable_dirs`].
    Root { path: PathBuf, error: io::Error },
    /// The cancellation flag was raised: shutdown, or the root left the catalog.
    Cancelled,
}

impl std::fmt::Display for WalkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WalkError::Root { path, error } => {
                write!(f, "could not measure {}: {error}", path.display())
            }
            WalkError::Cancelled => f.write_str("measurement cancelled"),
        }
    }
}

impl std::error::Error for WalkError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            WalkError::Root { error, .. } => Some(error),
            WalkError::Cancelled => None,
        }
    }
}

/// Consulted before each directory is entered and every [`ENTRIES_PER_PAUSE`] entries within one.
/// Returns how long it rested, so the walk can report its working time apart from its pacing.
/// Tests also use it as a hook to change the tree mid-walk.
pub trait Pacer {
    fn checkpoint(&mut self) -> Duration;
    /// A walk starts: the time from here counts as work again.
    fn resume(&mut self) {}
    /// A walk ended: the time until the next [`Pacer::resume`] is idle, not work.
    fn suspend(&mut self) {}
}

/// Never rests. For callers that must not be slowed down, such as tests.
pub struct NoPacing;

impl Pacer for NoPacing {
    fn checkpoint(&mut self) -> Duration {
        Duration::ZERO
    }
}

/// Rests as long as it worked once each slice is used up, so walking takes at most about half the
/// wall time. This is the limiter that works on every disk, since an I/O priority class is ignored
/// by the `none` scheduler that NVMe and many virtio disks use (plan §4.4).
///
/// The slice fills across walks: a pacer shared by consecutive walks (one per lane) paces a run of
/// small roots too, where one per walk would never reach a full slice. Only working time fills it:
/// the time between [`Pacer::suspend`] and [`Pacer::resume`], when the lane is idle, does not count,
/// or the first walk after an idle lane would rest as long as the lane was idle. A new pacer is
/// working. Work between two checkpoints is not interrupted, so one slow call can exceed a slice.
pub struct DutyPacer {
    slice: Duration,
    /// Work since the last rest, up to the last suspension.
    worked: Duration,
    /// When the current stretch of work began; `None` while suspended.
    since: Option<Instant>,
}

impl DutyPacer {
    pub fn new(slice: Duration) -> Self {
        Self {
            slice,
            worked: Duration::ZERO,
            since: Some(Instant::now()),
        }
    }
}

impl Pacer for DutyPacer {
    fn checkpoint(&mut self) -> Duration {
        let worked = self.worked + self.since.map_or(Duration::ZERO, |since| since.elapsed());
        if worked < self.slice {
            return Duration::ZERO;
        }
        std::thread::sleep(worked);
        self.worked = Duration::ZERO;
        self.since = Some(Instant::now());
        worked
    }

    fn resume(&mut self) {
        if self.since.is_none() {
            self.since = Some(Instant::now());
        }
    }

    fn suspend(&mut self) {
        if let Some(since) = self.since.take() {
            self.worked += since.elapsed();
        }
    }
}

/// The directory to walk for a project checkout: the nearest directory at or above `dir` holding a
/// `.git` entry (a directory, or the file of a linked worktree), so a project rooted in a
/// subdirectory of its repository is measured over the same extent as its threads' worktrees.
/// `dir` itself when no `.git` is found.
///
/// Like Git's own discovery, the search does not cross a filesystem boundary. Unlike it, any
/// `.git` entry counts, valid repository or not, and a project inside a larger repository (a home
/// directory tracked for its dotfiles, say) is measured as that whole repository.
pub fn repository_top_level(dir: &Path) -> io::Result<PathBuf> {
    top_level_within(dir, None)
}

/// [`repository_top_level`], searching no higher than `ceiling` (canonical) when given, so a test
/// is independent of whatever repository its temporary directory happens to sit in.
fn top_level_within(dir: &Path, ceiling: Option<&Path>) -> io::Result<PathBuf> {
    let dir = std::fs::canonicalize(dir)?;
    let dev = std::fs::metadata(&dir)?.dev();
    for ancestor in dir.ancestors() {
        // An ancestor that cannot be examined ends the search like a boundary does: the walk then
        // covers less than Git would, which the walked path in the result shows.
        match std::fs::metadata(ancestor) {
            Ok(metadata) if metadata.dev() == dev => {}
            _ => break,
        }
        if std::fs::symlink_metadata(ancestor.join(".git")).is_ok() {
            return Ok(ancestor.to_path_buf());
        }
        if Some(ancestor) == ceiling {
            break;
        }
    }
    Ok(dir)
}

/// Measure `root` with the production limits. See [`measure_with_limits`].
pub fn measure(
    root: &Path,
    exclude: Option<(u64, u64)>,
    pacer: &mut dyn Pacer,
    cancel: &AtomicBool,
) -> Result<Measurement, WalkError> {
    measure_with_limits(root, exclude, WalkLimits::default(), pacer, cancel)
}

/// Walk `root` (followed if it is a symlink) and everything below it on the same filesystem.
///
/// Everything below the root is reached relative to its parent's open handle (`openat`,
/// `fstatat`), never by path: the walk cannot be led outside the tree by a directory swapped for a
/// symlink while it runs, and no path is ever too long to open.
///
/// - Symlinks below the root are counted as links, never followed.
/// - A directory on another filesystem, or the directory whose `(st_dev, st_ino)` is `exclude`
///   (Giskard's data directory, when a checkout contains it), is skipped with everything in it.
/// - A file with several hard links counts once, in the first directory that reaches it. A
///   directory's files are counted before its subdirectories, which are entered in byte order of
///   their names, so that attribution is the same on every walk.
/// - Entries that vanish or change type during the walk are skipped silently: builds delete and
///   replace files all the time.
///
/// Open handles: one per directory between the root and the one being listed.
pub(crate) fn measure_with_limits(
    root: &Path,
    exclude: Option<(u64, u64)>,
    limits: WalkLimits,
    pacer: &mut dyn Pacer,
    cancel: &AtomicBool,
) -> Result<Measurement, WalkError> {
    let started = Instant::now();
    let root_error = |error: io::Error| WalkError::Root {
        path: root.to_path_buf(),
        error,
    };
    // Followed if it is a symlink, unlike anything below it. A file is refused with `ENOTDIR`.
    let root_fd = rustix::fs::openat(rustix::fs::CWD, root, DIRECTORY_FLAGS, Mode::empty())
        .map_err(|errno| root_error(errno.into()))?;
    let root_entry = rustix::fs::fstat(&root_fd)
        .map(|stat| Entry::of(&stat))
        .map_err(|errno| root_error(errno.into()))?;
    if cancel.load(Ordering::Relaxed) {
        return Err(WalkError::Cancelled);
    }
    let mut walk = Walk {
        root_dev: root_entry.dev,
        exclude,
        linked: HashSet::new(),
        entries: 1,
        unreadable_dirs: 0,
        pacer,
        cancel,
        slept: Duration::ZERO,
        cancelled: false,
    };
    let mut root_frame = Frame::new(PathBuf::new(), root_entry.bytes);
    let complete = walk.read(&mut root_frame, root_fd).map_err(root_error)?;
    if walk.cancelled {
        return Err(WalkError::Cancelled);
    }
    // Listable but not searchable: the names are there, nothing about them is. Reporting zero
    // bytes as a partial result would look like an empty workspace.
    if !complete && walk.entries == 1 {
        return Err(root_error(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "its entries could not be examined",
        )));
    }

    let mut stack = vec![root_frame];
    let mut large_dirs = Vec::new();
    let mut bytes = 0;
    while let Some(top) = stack.last_mut() {
        if let Some((name, listed)) = top.subdirs.pop() {
            // Only a frame holding its directory's handle ever has subdirectories queued.
            let Some(parent) = top.dir.as_ref() else {
                continue;
            };
            let mut frame = Frame::new(
                top.rel.join(OsStr::from_bytes(name.to_bytes())),
                listed.bytes,
            );
            walk.pause();
            if walk.cancelled {
                return Err(WalkError::Cancelled);
            }
            match open_subdirectory(parent, &name, listed) {
                Ok(Some(fd)) => {
                    if walk.read(&mut frame, fd).is_err() {
                        walk.unreadable_dirs += 1;
                    }
                }
                // Gone or replaced; its own blocks were counted when its parent was listed.
                Ok(None) => {}
                Err(_) => walk.unreadable_dirs += 1,
            }
            if walk.cancelled {
                return Err(WalkError::Cancelled);
            }
            stack.push(frame);
            continue;
        }
        // Every subdirectory is done: the directory's size is final, and its handle is closed as
        // the frame drops.
        let Some(done) = stack.pop() else { break };
        let is_root = stack.is_empty();
        // `accounted <= total` holds by induction: each is a sum over the same children.
        let listed = !is_root && done.total - done.accounted >= limits.large_dir_min;
        let accounted = if listed { done.total } else { done.accounted };
        match stack.last_mut() {
            Some(parent) => {
                parent.total += done.total;
                parent.accounted += accounted;
            }
            None => bytes = done.total,
        }
        if listed {
            large_dirs.push(LargeDir {
                path: done.rel,
                bytes: done.total,
            });
        }
    }

    large_dirs.sort_by(|a, b| b.bytes.cmp(&a.bytes).then_with(|| a.path.cmp(&b.path)));
    large_dirs.truncate(limits.large_dir_limit);
    Ok(Measurement {
        bytes,
        entries: walk.entries,
        unreadable_dirs: walk.unreadable_dirs,
        large_dirs,
        duration: started.elapsed().saturating_sub(walk.slept),
    })
}

const DIRECTORY_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::CLOEXEC);

/// Open a subdirectory listed earlier, relative to its parent's handle and without following a
/// symlink. `None` when it is no longer that directory: deleted, replaced by a file or a symlink,
/// or replaced by another directory, whose filesystem and identity were never checked.
fn open_subdirectory(parent: &Dir, name: &CStr, listed: Entry) -> io::Result<Option<OwnedFd>> {
    let flags = DIRECTORY_FLAGS.union(OFlags::NOFOLLOW);
    let fd = match rustix::fs::openat(parent.fd()?, name, flags, Mode::empty()) {
        Ok(fd) => fd,
        Err(Errno::NOENT | Errno::NOTDIR | Errno::LOOP) => return Ok(None),
        Err(errno) => return Err(errno.into()),
    };
    let opened = Entry::of(&rustix::fs::fstat(&fd)?);
    if (opened.dev, opened.ino) != (listed.dev, listed.ino) {
        return Ok(None);
    }
    Ok(Some(fd))
}

/// What the walk needs from one `stat`.
#[derive(Debug, Clone, Copy)]
struct Entry {
    dev: u64,
    ino: u64,
    nlink: u64,
    /// `st_blocks` is in 512-byte units whatever the filesystem's block size.
    bytes: u64,
    is_dir: bool,
}

impl Entry {
    // The `stat` fields' integer types differ between architectures; on some these conversions
    // are the identity.
    #[allow(clippy::useless_conversion, clippy::unnecessary_fallible_conversions)]
    fn of(stat: &Stat) -> Self {
        Self {
            dev: u64::from(stat.st_dev),
            ino: u64::from(stat.st_ino),
            nlink: u64::from(stat.st_nlink),
            // Never negative; a file of 8 EiB would be needed to overflow.
            bytes: u64::try_from(stat.st_blocks).unwrap_or(0) * 512,
            is_dir: FileType::from_raw_mode(stat.st_mode) == FileType::Directory,
        }
    }
}

/// The walk's state that outlives one directory.
struct Walk<'a> {
    root_dev: u64,
    exclude: Option<(u64, u64)>,
    /// Files with more than one link already counted. Only those enter, so this grows with the
    /// tree's hard links, not its size; Cargo's `target/` is full of them.
    linked: HashSet<(u64, u64)>,
    entries: u64,
    unreadable_dirs: u64,
    pacer: &'a mut dyn Pacer,
    cancel: &'a AtomicBool,
    slept: Duration,
    /// Set by [`Walk::pause`] once the flag is seen; the caller stops at its next check.
    cancelled: bool,
}

/// A directory being walked. Its `total` grows as its files are counted and its subdirectories
/// finish; `accounted` is how much of that total listed descendants already explain.
struct Frame {
    /// The open directory, kept while its subdirectories are opened relative to it. `None` when
    /// it could not be opened or listed; it then has no subdirectories either.
    dir: Option<Dir>,
    rel: PathBuf,
    total: u64,
    accounted: u64,
    /// Subdirectories still to enter, as listed, in reverse byte order of their names so `pop`
    /// yields them in byte order.
    subdirs: Vec<(CString, Entry)>,
}

impl Frame {
    fn new(rel: PathBuf, own_bytes: u64) -> Self {
        Self {
            dir: None,
            rel,
            total: own_bytes,
            accounted: 0,
            subdirs: Vec::new(),
        }
    }
}

impl Walk<'_> {
    /// Rest if the pacer says so, then look at the cancellation flag: a cancellation raised during
    /// a rest is seen before any more work.
    fn pause(&mut self) {
        self.slept += self.pacer.checkpoint();
        if self.cancel.load(Ordering::Relaxed) {
            self.cancelled = true;
        }
    }

    /// List the directory open on `fd` into `frame`: count its files, queue its subdirectories.
    /// Returns whether every entry could be examined; one that could not marks the directory
    /// unreadable once, and the rest are still counted. Stops early, with [`Walk::cancelled`] set,
    /// when cancelled.
    fn read(&mut self, frame: &mut Frame, fd: OwnedFd) -> io::Result<bool> {
        let mut dir = Dir::new(fd)?;
        // Names first, then one `fstatat` each against the same handle: the stream and the stats
        // cannot share the handle's borrow. Listing a huge flat directory is work too, so it
        // pauses at the same interval as the stats.
        let mut names = Vec::new();
        let mut incomplete = false;
        let mut listed: u64 = 0;
        while let Some(entry) = dir.read() {
            listed += 1;
            if listed.is_multiple_of(ENTRIES_PER_PAUSE) {
                self.pause();
                if self.cancelled {
                    return Ok(false);
                }
            }
            match entry {
                Ok(entry) => {
                    let name = entry.file_name();
                    if name != c"." && name != c".." {
                        names.push(name.to_owned());
                    }
                }
                Err(_) => {
                    incomplete = true;
                    break;
                }
            }
        }
        let fd = dir.fd()?;
        for (index, name) in names.into_iter().enumerate() {
            if (index as u64 + 1).is_multiple_of(ENTRIES_PER_PAUSE) {
                self.pause();
                if self.cancelled {
                    break;
                }
            }
            let entry = match rustix::fs::statat(fd, &name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) => Entry::of(&stat),
                Err(Errno::NOENT) => continue,
                Err(_) => {
                    incomplete = true;
                    continue;
                }
            };
            self.entries += 1;
            if entry.is_dir {
                let other_filesystem = entry.dev != self.root_dev;
                let excluded = self.exclude == Some((entry.dev, entry.ino));
                if !other_filesystem && !excluded {
                    frame.subdirs.push((name, entry));
                }
            } else if entry.nlink <= 1 || self.linked.insert((entry.dev, entry.ino)) {
                frame.total += entry.bytes;
            }
        }
        if incomplete {
            self.unreadable_dirs += 1;
        }
        frame.subdirs.sort_unstable_by(|a, b| b.0.cmp(&a.0));
        frame.dir = Some(dir);
        Ok(!incomplete)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    const KIB: u64 = 1024;

    /// Incompressible content, so a compressing filesystem still allocates what the tests expect.
    fn write(path: &Path, len: u64) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut state = 0x9E37_79B9_7F4A_7C15_u64 ^ len;
        let data: Vec<u8> = (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()[0]
            })
            .collect();
        std::fs::write(path, data).unwrap();
    }

    /// Allocated bytes of one entry, computed here rather than through the code under test.
    fn blocks(path: &Path) -> u64 {
        std::fs::symlink_metadata(path).unwrap().blocks() * 512
    }

    /// An independent `du`: every entry's blocks, recursively, no hard-link handling.
    fn du(path: &Path) -> u64 {
        let mut total = blocks(path);
        if std::fs::symlink_metadata(path).unwrap().is_dir() {
            for entry in std::fs::read_dir(path).unwrap() {
                total += du(&entry.unwrap().path());
            }
        }
        total
    }

    fn limits(large_dir_min: u64) -> WalkLimits {
        WalkLimits {
            large_dir_min,
            large_dir_limit: LARGE_DIR_LIMIT,
        }
    }

    fn walk(root: &Path, large_dir_min: u64) -> Measurement {
        measure_with_limits(
            root,
            None,
            limits(large_dir_min),
            &mut NoPacing,
            &AtomicBool::new(false),
        )
        .unwrap()
    }

    fn listed(measurement: &Measurement) -> Vec<String> {
        measurement
            .large_dirs
            .iter()
            .map(|dir| dir.path.display().to_string())
            .collect()
    }

    /// Sets a directory's mode, and restores it on drop, so a failing assertion cannot leave
    /// behind a temporary directory that its own cleanup is not allowed to delete.
    struct ModeGuard(PathBuf);
    impl ModeGuard {
        fn set(path: &Path, mode: u32) -> Self {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
            Self(path.to_path_buf())
        }
    }
    impl Drop for ModeGuard {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    struct Hook<F: FnMut()>(F);
    impl<F: FnMut()> Pacer for Hook<F> {
        fn checkpoint(&mut self) -> Duration {
            (self.0)();
            Duration::ZERO
        }
    }

    #[test]
    fn bytes_are_the_allocated_blocks_of_every_entry() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(&root.join("a.bin"), 100 * KIB);
        write(&root.join("src/lib.rs"), 3 * KIB);
        write(&root.join("src/deep/er/x.txt"), 70 * KIB);
        std::fs::create_dir(root.join("empty")).unwrap();
        std::os::unix::fs::symlink("src/lib.rs", root.join("link")).unwrap();

        let measurement = walk(root, u64::MAX);
        assert_eq!(measurement.bytes, du(root));
        assert!(measurement.bytes >= 173 * KIB);
        // root, a.bin, src, lib.rs, deep, er, x.txt, empty, link
        assert_eq!(measurement.entries, 9);
        assert_eq!(measurement.unreadable_dirs, 0);
        assert!(measurement.large_dirs.is_empty());
    }

    #[test]
    fn a_sparse_file_counts_its_allocation_not_its_length() {
        let dir = tempfile::tempdir().unwrap();
        let file = std::fs::File::create(dir.path().join("sparse")).unwrap();
        file.set_len(64 * 1024 * KIB).unwrap();
        assert!(walk(dir.path(), u64::MAX).bytes < 1024 * KIB);
    }

    #[test]
    fn a_symlink_below_the_root_is_counted_not_followed() {
        let outside = tempfile::tempdir().unwrap();
        write(&outside.path().join("big.bin"), 512 * KIB);
        write(&outside.path().join("tree/inner.bin"), 512 * KIB);
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::os::unix::fs::symlink(outside.path().join("big.bin"), root.join("file-link")).unwrap();
        std::os::unix::fs::symlink(outside.path().join("tree"), root.join("dir-link")).unwrap();

        let measurement = walk(root, u64::MAX);
        assert_eq!(measurement.bytes, du(root));
        assert!(measurement.bytes < 512 * KIB);
    }

    #[test]
    fn a_symlinked_root_is_followed() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        write(&real.join("data.bin"), 256 * KIB);
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();

        assert_eq!(walk(&link, u64::MAX).bytes, du(&real));
        assert_eq!(walk(&real, u64::MAX).bytes, du(&real));
    }

    #[test]
    fn hard_links_count_once_in_the_first_directory_reached() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        // Sibling directories are entered in byte order of their names, whichever holds the
        // original and whichever was created first.
        write(&root.join("p1/z/original.bin"), 256 * KIB);
        std::fs::create_dir(root.join("p1/a")).unwrap();
        std::fs::hard_link(root.join("p1/z/original.bin"), root.join("p1/a/link.bin")).unwrap();
        write(&root.join("p2/a/original.bin"), 256 * KIB);
        std::fs::create_dir(root.join("p2/z")).unwrap();
        std::fs::hard_link(root.join("p2/a/original.bin"), root.join("p2/z/link.bin")).unwrap();
        // Byte order, not alphabetical order: 'B' (0x42) comes before 'a' (0x61).
        write(&root.join("p3/a/original.bin"), 256 * KIB);
        std::fs::create_dir(root.join("p3/B")).unwrap();
        std::fs::hard_link(root.join("p3/a/original.bin"), root.join("p3/B/link.bin")).unwrap();
        // A directory's own files come before its subdirectories, even one named earlier.
        write(&root.join("p4/a/original.bin"), 256 * KIB);
        std::fs::hard_link(root.join("p4/a/original.bin"), root.join("p4/z.bin")).unwrap();
        let file = blocks(&root.join("p1/z/original.bin"));

        let measurement = walk(root, 128 * KIB);
        assert_eq!(measurement.bytes, du(root) - 4 * file);
        let mut got = listed(&measurement);
        got.sort();
        assert_eq!(got, ["p1/a", "p2/a", "p3/B", "p4"]);
    }

    #[test]
    fn the_excluded_directory_is_skipped_with_everything_in_it() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(&root.join("keep/a.bin"), 64 * KIB);
        write(&root.join("data/projects/x/big.bin"), 512 * KIB);
        let data = std::fs::metadata(root.join("data")).unwrap();

        let measurement = measure_with_limits(
            root,
            Some((data.dev(), data.ino())),
            limits(u64::MAX),
            &mut NoPacing,
            &AtomicBool::new(false),
        )
        .unwrap();
        assert_eq!(measurement.bytes, du(root) - du(&root.join("data")));
    }

    #[test]
    fn a_directory_deleted_or_replaced_during_the_walk_is_skipped_silently() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        write(&root.join("gone/inner/file.bin"), 64 * KIB);
        write(&root.join("replaced/file.bin"), 64 * KIB);
        write(&root.join("stays/file.bin"), 64 * KIB);
        let mut first = true;
        let mut pacer = Hook(|| {
            if std::mem::take(&mut first) {
                std::fs::remove_dir_all(root.join("gone")).unwrap();
                std::fs::remove_dir_all(root.join("replaced")).unwrap();
                std::fs::write(root.join("replaced"), b"now a file").unwrap();
            }
        });

        let measurement = measure_with_limits(
            &root,
            None,
            limits(u64::MAX),
            &mut pacer,
            &AtomicBool::new(false),
        )
        .unwrap();
        assert_eq!(measurement.unreadable_dirs, 0);
        assert!(measurement.bytes >= 64 * KIB);
    }

    #[test]
    fn a_directory_swapped_during_the_walk_is_not_entered() {
        let outside = tempfile::tempdir().unwrap();
        write(&outside.path().join("big.bin"), 512 * KIB);
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        write(&root.join("to-symlink/file.bin"), KIB);
        write(&root.join("to-other-dir/file.bin"), KIB);
        let mut first = true;
        let mut pacer = Hook(|| {
            if std::mem::take(&mut first) {
                // Swapped for a symlink to a large tree elsewhere: must not be followed.
                std::fs::remove_dir_all(root.join("to-symlink")).unwrap();
                std::os::unix::fs::symlink(outside.path(), root.join("to-symlink")).unwrap();
                // Swapped for another directory, never checked for filesystem or exclusion.
                std::fs::rename(root.join("to-other-dir"), root.join("moved-away")).unwrap();
                write(&root.join("to-other-dir/big.bin"), 512 * KIB);
            }
        });

        let measurement = measure_with_limits(
            &root,
            None,
            limits(u64::MAX),
            &mut pacer,
            &AtomicBool::new(false),
        )
        .unwrap();
        assert_eq!(measurement.unreadable_dirs, 0);
        assert!(measurement.bytes < 512 * KIB, "{measurement:?}");
    }

    #[test]
    fn a_path_longer_than_path_max_is_measured() {
        let dir = tempfile::tempdir().unwrap();
        let levels = 25;
        let name = "d".repeat(200);
        let mut fd: OwnedFd =
            rustix::fs::openat(rustix::fs::CWD, dir.path(), DIRECTORY_FLAGS, Mode::empty())
                .unwrap();
        for _ in 0..levels {
            rustix::fs::mkdirat(&fd, name.as_str(), Mode::from_raw_mode(0o755)).unwrap();
            fd = rustix::fs::openat(&fd, name.as_str(), DIRECTORY_FLAGS, Mode::empty()).unwrap();
        }
        let file = rustix::fs::openat(
            &fd,
            "deep.bin",
            OFlags::WRONLY | OFlags::CREATE | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o644),
        )
        .unwrap();
        std::io::Write::write_all(&mut std::fs::File::from(file), &[0x5A; 64 * 1024]).unwrap();
        assert!(levels * (name.len() + 1) > 4096, "deeper than PATH_MAX");

        let measurement = walk(dir.path(), u64::MAX);
        assert_eq!(measurement.unreadable_dirs, 0);
        assert_eq!(measurement.entries, 1 + levels as u64 + 1);
        assert!(measurement.bytes >= 64 * KIB);
    }

    #[test]
    fn an_unreadable_directory_is_counted_and_the_rest_measured() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(&root.join("locked/secret.bin"), 64 * KIB);
        write(&root.join("open/file.bin"), 64 * KIB);
        let locked = root.join("locked");
        let mode = ModeGuard::set(&locked, 0o000);
        // Permissions do not bind root, so there would be nothing to observe.
        let applies = std::fs::read_dir(&locked).is_err();
        let measurement = walk(root, u64::MAX);
        // Readable again for the reference `du` below.
        drop(mode);
        if !applies {
            return;
        }
        assert_eq!(measurement.unreadable_dirs, 1);
        assert!(measurement.bytes >= 64 * KIB);
        assert!(measurement.bytes < du(root));
    }

    #[test]
    fn a_listable_but_unsearchable_directory_is_counted() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(&root.join("noexec/file.bin"), 64 * KIB);
        let noexec = root.join("noexec");
        let _mode = ModeGuard::set(&noexec, 0o400);
        let applies = std::fs::symlink_metadata(noexec.join("file.bin")).is_err();
        let measurement = walk(root, u64::MAX);
        if !applies {
            return;
        }
        assert_eq!(measurement.unreadable_dirs, 1);
    }

    #[test]
    fn a_missing_non_directory_or_unsearchable_root_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing");
        let file = dir.path().join("file");
        write(&file, KIB);
        let noexec = dir.path().join("noexec");
        write(&noexec.join("file.bin"), KIB);
        let _mode = ModeGuard::set(&noexec, 0o400);
        let applies = std::fs::symlink_metadata(noexec.join("file.bin")).is_err();

        let mut roots = vec![&missing, &file];
        if applies {
            roots.push(&noexec);
        }
        for root in roots {
            let error = measure(root, None, &mut NoPacing, &AtomicBool::new(false)).unwrap_err();
            assert!(
                matches!(&error, WalkError::Root { path, .. } if path == root),
                "{error}"
            );
        }
    }

    #[test]
    fn cancellation_stops_the_walk() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(&root.join("a/file.bin"), KIB);
        write(&root.join("b/file.bin"), KIB);

        // Raised before the walk, even of a root with no subdirectories.
        let flat = tempfile::tempdir().unwrap();
        write(&flat.path().join("only.bin"), KIB);
        let cancelled = AtomicBool::new(true);
        for root in [root, flat.path()] {
            let before = measure(root, None, &mut NoPacing, &cancelled);
            assert!(matches!(before, Err(WalkError::Cancelled)));
        }

        // Raised during a rest: seen before the next directory is read.
        let cancel = AtomicBool::new(false);
        let mut pacer = Hook(|| cancel.store(true, Ordering::Relaxed));
        let during = measure(root, None, &mut pacer, &cancel);
        assert!(matches!(during, Err(WalkError::Cancelled)));
    }

    #[test]
    fn a_huge_flat_directory_is_paced_and_cancellable() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let count = 3 * ENTRIES_PER_PAUSE;
        for index in 0..count {
            std::fs::write(root.join(format!("f{index}")), b"").unwrap();
        }
        let mut pauses = 0;
        let mut pacer = Hook(|| pauses += 1);
        let measurement = measure(root, None, &mut pacer, &AtomicBool::new(false)).unwrap();
        assert_eq!(measurement.entries, count + 1);
        // Every 1024 names listed, then every 1024 entries examined.
        assert_eq!(pauses, 6);

        // Cancelled at the first pause, which comes while the names are being listed.
        let cancel = AtomicBool::new(false);
        let mut pauses = 0;
        let mut pacer = Hook(|| {
            pauses += 1;
            cancel.store(true, Ordering::Relaxed);
        });
        let cancelled = measure(root, None, &mut pacer, &cancel);
        assert!(matches!(cancelled, Err(WalkError::Cancelled)));
        assert_eq!(pauses, 1);
    }

    #[test]
    fn large_directories_are_the_ones_that_explain_the_total() {
        // Shaped like a Cargo `target/` (plan §3.4), at a test-sized threshold of 256 KiB.
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(&root.join("target/CACHEDIR.TAG"), 100);
        // Listed: well over the threshold on its own.
        write(&root.join("target/debug/deps/libbig.rlib"), 600 * KIB);
        // Listed: no child reaches the threshold, but together they do.
        for crate_dir in ["c1", "c2", "c3"] {
            write(
                &root.join(format!("target/debug/incremental/{crate_dir}/query.bin")),
                120 * KIB,
            );
        }
        // Not listed on its own; with the binary it is what `target/debug` adds beyond its listed
        // children, so `target/debug` is listed too.
        write(&root.join("target/debug/build/out.bin"), 100 * KIB);
        write(&root.join("target/debug/giskard-server"), 200 * KIB);

        let measurement = walk(root, 256 * KIB);
        assert_eq!(
            listed(&measurement),
            [
                "target/debug",
                "target/debug/deps",
                "target/debug/incremental"
            ]
        );
        assert_eq!(
            measurement.large_dirs[0].bytes,
            du(&root.join("target/debug"))
        );
        assert_eq!(measurement.bytes, du(root));
    }

    #[test]
    fn the_root_is_never_listed() {
        let dir = tempfile::tempdir().unwrap();
        write(&dir.path().join("big.bin"), 300 * KIB);
        assert!(walk(dir.path(), 100 * KIB).large_dirs.is_empty());
    }

    #[test]
    fn what_listed_descendants_explain_passes_through_unlisted_directories() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(&root.join("x/y/z/big.bin"), 300 * KIB);
        write(&root.join("x/y/small.bin"), 8 * KIB);
        write(&root.join("x/small.bin"), 8 * KIB);
        assert_eq!(listed(&walk(root, 200 * KIB)), ["x/y/z"]);
    }

    #[test]
    fn the_largest_are_kept_up_to_the_limit() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for index in 0..12_u64 {
            write(
                &root.join(format!("d{index:02}/file.bin")),
                (200 + 8 * index) * KIB,
            );
        }
        let expected: Vec<String> = (2..12).rev().map(|index| format!("d{index:02}")).collect();
        assert_eq!(listed(&walk(root, 100 * KIB)), expected);
    }

    #[test]
    fn duration_excludes_the_pacers_rests() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(&root.join("a/file.bin"), KIB);
        write(&root.join("b/file.bin"), KIB);
        let rest = Duration::from_millis(40);
        /// Rests, and says so, at each of the two subdirectories.
        struct Resting(Duration);
        impl Pacer for Resting {
            fn checkpoint(&mut self) -> Duration {
                std::thread::sleep(self.0);
                self.0
            }
        }

        let started = Instant::now();
        let measurement = measure(root, None, &mut Resting(rest), &AtomicBool::new(false)).unwrap();
        let wall = started.elapsed();
        assert!(wall >= 2 * rest, "{wall:?}");
        assert!(
            measurement.duration + 2 * rest <= wall,
            "{measurement:?} {wall:?}"
        );
    }

    #[test]
    fn the_duty_pacer_does_not_rest_within_a_slice() {
        let mut pacer = DutyPacer::new(Duration::from_secs(3600));
        assert_eq!(pacer.checkpoint(), Duration::ZERO);
        assert_eq!(pacer.checkpoint(), Duration::ZERO);
    }

    #[test]
    fn the_duty_pacer_rests_as_long_as_it_worked_once_a_slice_is_used() {
        let mut pacer = DutyPacer::new(Duration::from_millis(1));
        spin(Duration::from_millis(3));
        let started = Instant::now();
        let rested = pacer.checkpoint();
        assert!(rested >= Duration::from_millis(3), "{rested:?}");
        assert!(started.elapsed() >= rested);
    }

    fn spin(duration: Duration) {
        let started = Instant::now();
        while started.elapsed() < duration {}
    }

    /// A lane's pacer outlives its walks; the lane idling between them must not count as work.
    #[test]
    fn the_duty_pacer_does_not_count_time_suspended() {
        let mut pacer = DutyPacer::new(Duration::from_millis(100));
        pacer.suspend();
        std::thread::sleep(Duration::from_millis(150));
        pacer.resume();
        assert_eq!(pacer.checkpoint(), Duration::ZERO);
    }

    /// Work fills the slice across walks, so a run of small roots is paced too.
    #[test]
    fn the_duty_pacer_counts_work_across_a_suspension() {
        let mut pacer = DutyPacer::new(Duration::from_millis(100));
        spin(Duration::from_millis(60));
        pacer.suspend();
        std::thread::sleep(Duration::from_millis(200));
        pacer.resume();
        spin(Duration::from_millis(60));
        let rested = pacer.checkpoint();
        assert!(rested >= Duration::from_millis(120), "{rested:?}");
        assert!(
            rested < Duration::from_millis(320),
            "idle time counted: {rested:?}"
        );
    }

    #[test]
    fn the_repository_top_level_is_the_nearest_git_entry_above() {
        let dir = tempfile::tempdir().unwrap();
        let base = std::fs::canonicalize(dir.path()).unwrap();
        let top = |path: &Path| top_level_within(path, Some(&base)).unwrap();

        let repo = base.join("repo");
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        std::fs::create_dir_all(repo.join("packages/api")).unwrap();
        assert_eq!(top(&repo.join("packages/api")), repo);
        assert_eq!(top(&repo), repo);

        // A linked worktree has a `.git` file, not a directory.
        let linked = base.join("linked");
        std::fs::create_dir_all(linked.join("sub")).unwrap();
        std::fs::write(linked.join(".git"), "gitdir: /elsewhere\n").unwrap();
        assert_eq!(top(&linked.join("sub")), linked);

        let plain = base.join("plain/dir");
        std::fs::create_dir_all(&plain).unwrap();
        assert_eq!(top(&plain), plain);

        assert!(repository_top_level(&base.join("missing")).is_err());
    }
}
