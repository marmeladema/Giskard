//! Which files a thread's file views may open (spec §11.2).
//!
//! The regular files inside the thread's workspace or one of `browse.roots`, the boundary the
//! picker and project creation share (`/` by default). Every path is canonicalized before the
//! check, so `..` and symlinks cannot leave them.

use std::path::{Path, PathBuf};

/// Where one thread's file views resolve paths, and which of them they may open.
#[derive(Debug, Clone)]
pub struct FileScope {
    /// Where a relative path resolves. `None` when it cannot be canonicalized (the directory is
    /// gone), which leaves absolute paths only.
    workspace: Option<PathBuf>,
    browse_roots: Vec<String>,
}

impl FileScope {
    pub fn new(workspace: &Path, browse_roots: Vec<String>) -> Self {
        Self {
            workspace: workspace.canonicalize().ok(),
            browse_roots,
        }
    }

    /// `requested`, canonicalized, when it names a regular file this scope may open. A relative
    /// path resolves against the workspace.
    ///
    /// Anything but a regular file is refused here because opening a FIFO blocks until something
    /// writes to it, and reading a device may never end.
    pub fn resolve(&self, requested: &str) -> Option<PathBuf> {
        let requested = Path::new(requested);
        let candidate = if requested.is_absolute() {
            requested.to_path_buf()
        } else {
            self.workspace.as_ref()?.join(requested)
        };
        let canonical = candidate.canonicalize().ok()?;
        let in_workspace = self
            .workspace
            .as_ref()
            .is_some_and(|workspace| canonical.starts_with(workspace));
        let allowed = in_workspace || within_browse_roots(&canonical, &self.browse_roots);
        (allowed && canonical.is_file()).then_some(canonical)
    }

    /// How a resolved path is named back to the browser: relative inside the workspace, absolute
    /// anywhere else.
    pub fn display_path(&self, canonical: &Path) -> String {
        self.workspace
            .as_ref()
            .and_then(|workspace| canonical.strip_prefix(workspace).ok())
            .unwrap_or(canonical)
            .to_string_lossy()
            .into_owned()
    }
}

/// True when `path`, which is canonical, is inside one of `browse.roots`. A root that does not
/// resolve contains nothing.
pub(crate) fn within_browse_roots(path: &Path, roots: &[String]) -> bool {
    roots.iter().any(|root| {
        Path::new(root)
            .canonicalize()
            .is_ok_and(|root| path.starts_with(root))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    struct Fixture {
        _tmp: tempfile::TempDir,
        workspace: PathBuf,
        allowed: PathBuf,
        outside: PathBuf,
    }

    fn fixture() -> Fixture {
        let tmp = tempfile::TempDir::new().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let [workspace, allowed, outside] =
            ["workspace", "allowed", "outside"].map(|name| base.join(name));
        for dir in [&workspace, &allowed, &outside] {
            fs::create_dir_all(dir).unwrap();
            fs::write(dir.join("file.md"), "text").unwrap();
        }
        Fixture {
            _tmp: tmp,
            workspace,
            allowed,
            outside,
        }
    }

    impl Fixture {
        fn unrestricted(&self) -> FileScope {
            FileScope::new(&self.workspace, vec!["/".into()])
        }

        fn confined(&self) -> FileScope {
            FileScope::new(
                &self.workspace,
                vec![self.allowed.to_string_lossy().into_owned()],
            )
        }
    }

    #[test]
    fn with_the_root_directory_any_regular_file_opens() {
        let f = fixture();
        let scope = f.unrestricted();
        let outside = f.outside.join("file.md");

        let resolved = scope.resolve(outside.to_str().unwrap()).unwrap();

        assert_eq!(resolved, outside);
        assert_eq!(scope.display_path(&resolved), outside.to_string_lossy());
        assert_eq!(scope.resolve("../outside/file.md"), Some(outside));
    }

    #[test]
    fn a_relative_path_resolves_in_the_workspace() {
        let f = fixture();
        for scope in [f.unrestricted(), f.confined()] {
            let resolved = scope.resolve("file.md").unwrap();
            assert_eq!(resolved, f.workspace.join("file.md"));
            assert_eq!(scope.display_path(&resolved), "file.md");
        }
    }

    #[test]
    fn only_the_workspace_and_the_browse_roots_open() {
        let f = fixture();
        let scope = f.confined();
        let allowed = f.allowed.join("file.md");

        assert_eq!(scope.resolve(allowed.to_str().unwrap()), Some(allowed));
        assert_eq!(
            scope.resolve(f.outside.join("file.md").to_str().unwrap()),
            None
        );
        assert_eq!(scope.resolve("../outside/file.md"), None);
    }

    #[test]
    fn with_no_usable_browse_root_only_the_workspace_opens() {
        let f = fixture();
        let missing = f.allowed.join("gone").to_string_lossy().into_owned();
        for roots in [vec![], vec![String::new()], vec![missing]] {
            let scope = FileScope::new(&f.workspace, roots);

            assert_eq!(scope.resolve("file.md"), Some(f.workspace.join("file.md")));
            assert_eq!(
                scope.resolve(f.allowed.join("file.md").to_str().unwrap()),
                None
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_cannot_leave_the_workspace_or_the_browse_roots() {
        let f = fixture();
        for dir in [&f.workspace, &f.allowed] {
            let link = dir.join("link.md");
            std::os::unix::fs::symlink(f.outside.join("file.md"), &link).unwrap();
            assert_eq!(f.confined().resolve(link.to_str().unwrap()), None);
        }
    }

    #[test]
    fn only_regular_files_open() {
        let f = fixture();
        let scope = f.unrestricted();

        assert_eq!(scope.resolve("."), None);
        assert_eq!(scope.resolve("missing.md"), None);
        #[cfg(unix)]
        assert_eq!(scope.resolve("/dev/null"), None);
    }

    #[test]
    fn a_missing_workspace_leaves_absolute_paths() {
        let f = fixture();
        let scope = FileScope::new(&f.workspace.join("gone"), vec!["/".into()]);
        let outside = f.outside.join("file.md");

        assert_eq!(scope.resolve("file.md"), None);
        assert_eq!(scope.resolve(outside.to_str().unwrap()), Some(outside));
    }
}
