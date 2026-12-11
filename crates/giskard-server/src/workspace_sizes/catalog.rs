//! Which directories exist to be measured, rebuilt from the store on every tick (plan §3.1, §4.2
//! step 1).
//!
//! Loading is tolerant: a project or thread file that cannot be read is skipped, and the projects it
//! leaves incomplete are reported, so the schedule keeps their roots' last measurements instead of
//! dropping them.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use chrono::{DateTime, Utc};
use giskard_core::ids::{ProjectId, ThreadId};
use giskard_core::thread::ThreadKind;
use giskard_persist::store::{PersistStore, ThreadFile, ThreadGitWorkspace};
use tracing::{info, warn};

use crate::thread_graph::{project_workspace_root, resolve_git_workspace};

/// What a root is, and the directory its walk starts from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RootKind {
    /// A project's own directory. The walk covers the repository top level containing `dir`.
    Checkout { dir: PathBuf },
    /// The worktree recorded on `owner`, walked from `path`, the whole checkout Git created.
    Worktree {
        owner: ThreadId,
        archived: bool,
        path: PathBuf,
    },
}

/// One measured directory as the store describes it now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CatalogRoot {
    pub(crate) kind: RootKind,
    /// The projects it is listed under: one for a worktree, every project sharing the key for a
    /// checkout. Sorted by id.
    pub(crate) projects: Vec<ProjectId>,
    /// The latest `updated_at` of the threads working in it: for a checkout, every thread of its
    /// projects (R6). A turn commit bumps it, so it tells the schedule a turn ended.
    pub(crate) latest_activity: Option<DateTime<Utc>>,
}

/// Where one thread's work lands: the root it resolves to, and its project's checkout, which a
/// busy thread keeps busy too (R6). The same key for a thread working in the checkout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ThreadPlace {
    pub(crate) root: String,
    pub(crate) checkout: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Catalog {
    /// Keyed by `workspace_root`, the string the thread list shows (§3.1).
    pub(crate) roots: HashMap<String, CatalogRoot>,
    /// Every non-orphan thread, sub-agents included.
    pub(crate) threads: HashMap<ThreadId, ThreadPlace>,
    /// Projects that are listed but could not be read in full. A root of theirs missing from
    /// `roots` may only be hidden by the failure, so it is kept, not removed.
    pub(crate) incomplete_projects: HashSet<ProjectId>,
    /// The project index itself could not be read: nothing can be known to be gone.
    pub(crate) index_failed: bool,
}

impl Catalog {
    /// Whether a root the store no longer lists may still exist behind a load failure.
    pub(crate) fn may_hide(&self, root: &CatalogRoot) -> bool {
        self.index_failed
            || root
                .projects
                .iter()
                .any(|project| self.incomplete_projects.contains(project))
    }
}

/// One project as loaded: its checkout key and directory, and the threads that could be read.
pub(crate) struct LoadedProject {
    pub(crate) id: ProjectId,
    pub(crate) workspace_root: String,
    pub(crate) threads: Vec<ThreadFile>,
}

/// Builds the catalog from loaded projects. Pure, so the matching rules (§3.1, §3.2) are tested
/// without a store.
pub(crate) fn build(projects: Vec<LoadedProject>) -> Catalog {
    let mut catalog = Catalog::default();
    for project in projects {
        let checkout = project.workspace_root;
        let graph: HashMap<ThreadId, ThreadFile> = project
            .threads
            .into_iter()
            .filter(|thread| thread.kind != ThreadKind::Orphan)
            .map(|thread| (thread.id, thread))
            .collect();
        let mut project_activity = None;
        for thread in graph.values() {
            project_activity = project_activity.max(Some(thread.updated_at));
            let root = match resolve_git_workspace(&graph, thread) {
                Some((owner, workspace)) => {
                    let key = workspace.workspace_root().to_owned();
                    let entry = catalog.roots.entry(key.clone()).or_insert_with(|| {
                        let path = match workspace {
                            ThreadGitWorkspace::Worktree(worktree) => PathBuf::from(&worktree.path),
                        };
                        CatalogRoot {
                            kind: RootKind::Worktree {
                                owner: owner.id,
                                archived: owner.archived,
                                path,
                            },
                            projects: vec![project.id],
                            latest_activity: None,
                        }
                    });
                    entry.latest_activity = entry.latest_activity.max(Some(thread.updated_at));
                    key
                }
                None => checkout.clone(),
            };
            catalog.threads.insert(
                thread.id,
                ThreadPlace {
                    root,
                    checkout: checkout.clone(),
                },
            );
        }
        let entry = catalog
            .roots
            .entry(checkout.clone())
            .or_insert_with(|| CatalogRoot {
                kind: RootKind::Checkout {
                    dir: PathBuf::from(&checkout),
                },
                projects: Vec::new(),
                latest_activity: None,
            });
        if !entry.projects.contains(&project.id) {
            entry.projects.push(project.id);
            entry.projects.sort_by_key(|id| id.0);
        }
        entry.latest_activity = entry.latest_activity.max(project_activity);
    }
    catalog
}

/// A file the catalog reads, named for failure tracking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum CatalogFile {
    Index,
    Project(ProjectId),
    ThreadList(ProjectId),
    Thread(ProjectId, ThreadId),
}

/// Loads the catalog, remembering which files failed last time so each failure is logged when it
/// starts and when it ends, not on every tick.
#[derive(Default)]
pub(crate) struct CatalogLoader {
    // ENTITY-AUTHORITY-EXCEPTION:
    // Role: Remember which project and thread files failed to load on the previous tick.
    // Source of truth: The store's files; this only deduplicates log lines about them.
    // Structural reason: A failing file has no loaded authority, and the monitor reads files of
    //   threads that are never opened (R5).
    // Synchronization: Owned by the single monitor task.
    // Invalidation/removal: Replaced on every load by the set that failed in that load; a file that
    //   vanished drops out silently.
    failing: HashSet<CatalogFile>,
}

impl CatalogLoader {
    pub(crate) async fn load(&mut self, store: &PersistStore) -> Catalog {
        let mut failing = HashSet::new();
        let mut incomplete = HashSet::new();
        let mut projects = Vec::new();
        let index = store.load_project_index().await;
        let index = self.note(CatalogFile::Index, index, |_| true, &mut failing);
        let Some(index) = index else {
            self.failing = failing;
            return Catalog {
                index_failed: true,
                ..Catalog::default()
            };
        };
        for entry in index.projects {
            let id = entry.id;
            let config = store.load_project(id).await;
            let config = self.note(
                CatalogFile::Project(id),
                config,
                Option::is_some,
                &mut failing,
            );
            let Some(config) = config else {
                incomplete.insert(id);
                continue;
            };
            // A project listed in the index without its file is being created or deleted.
            let Some(config) = config else { continue };
            let ids = store.list_threads(id).await;
            let Some(ids) = self.note(CatalogFile::ThreadList(id), ids, |_| true, &mut failing)
            else {
                incomplete.insert(id);
                continue;
            };
            let mut threads = Vec::with_capacity(ids.len());
            for thread_id in ids {
                let loaded = store.load_thread(id, thread_id).await;
                let file = CatalogFile::Thread(id, thread_id);
                match self.note(file, loaded, Option::is_some, &mut failing) {
                    Some(Some(thread)) => threads.push(thread),
                    Some(None) => {}
                    None => {
                        incomplete.insert(id);
                    }
                }
            }
            projects.push(LoadedProject {
                id,
                workspace_root: project_workspace_root(&config).to_owned(),
                threads,
            });
        }
        self.failing = failing;
        let mut catalog = build(projects);
        catalog.incomplete_projects = incomplete;
        catalog
    }

    /// Logs a failure when it starts, and a recovery when the same file reads again. A file that
    /// is gone after failing (the store quarantines one that does not parse) is not a recovery:
    /// it drops out silently, like a deleted one.
    fn note<T>(
        &self,
        file: CatalogFile,
        result: Result<T, giskard_persist::PersistError>,
        present: impl FnOnce(&T) -> bool,
        failing: &mut HashSet<CatalogFile>,
    ) -> Option<T> {
        let (project_id, thread_id) = match file {
            CatalogFile::Index => (None, None),
            CatalogFile::Project(project) | CatalogFile::ThreadList(project) => {
                (Some(project), None)
            }
            CatalogFile::Thread(project, thread) => (Some(project), Some(thread)),
        };
        let project_id = project_id.map(tracing::field::display);
        let thread_id = thread_id.map(tracing::field::display);
        match result {
            Ok(value) => {
                if self.failing.contains(&file) && present(&value) {
                    info!(
                        action = "workspace_size_catalog_load_recovered",
                        project_id, thread_id, "workspace size catalog reads this file again"
                    );
                }
                Some(value)
            }
            Err(error) => {
                if !self.failing.contains(&file) {
                    warn!(action = "workspace_size_catalog_load_failed", project_id, thread_id, %error,
                        "workspace size catalog skips a file it cannot read; its workspaces keep their last sizes");
                }
                failing.insert(file);
                None
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use giskard_core::model::ModelRef;
    use giskard_core::token::TokenLedger;
    use giskard_core::turn::{Mode, PermissionPreset, TurnMode, TurnModel};
    use giskard_persist::store::ThreadWorktree;
    use tracing_test::traced_test;

    pub(crate) fn thread(id: ThreadId, project_id: ProjectId) -> ThreadFile {
        ThreadFile {
            revision: 0,
            version: 1,
            id,
            project_id,
            title: id.to_string(),
            harness_thread_id: format!("native-{id}"),
            harness: "codex".into(),
            parent_thread_id: None,
            spawned_by_turn_id: None,
            kind: ThreadKind::Primary,
            mode: TurnMode::Known(Mode::Build),
            current_model: TurnModel::Known(ModelRef {
                provider: "test".into(),
                model: "test".into(),
                reasoning_effort: None,
            }),
            context_window: 1,
            model_context_windows: HashMap::new(),
            permission_preset: PermissionPreset::AskFirst,
            model_efforts: HashMap::new(),
            tokens: TokenLedger::default(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
            archived: false,
            git_workspace: None,
        }
    }

    pub(crate) fn with_worktree(mut file: ThreadFile, path: &str) -> ThreadFile {
        file.git_workspace = Some(ThreadGitWorkspace::Worktree(ThreadWorktree {
            path: path.into(),
            workspace: None,
            branch: "giskard/worktree-01test".into(),
            base_commit: None,
            repo_root: "/repo".into(),
            common_dir: "/repo/.git".into(),
            git_dir: "/repo/.git/worktrees/t".into(),
        }));
        file
    }

    pub(crate) fn sub_agent(mut file: ThreadFile, parent: ThreadId) -> ThreadFile {
        file.kind = ThreadKind::Subagent;
        file.parent_thread_id = Some(parent);
        file
    }

    #[test]
    fn threads_map_to_their_worktree_or_the_checkout() {
        let project = ProjectId::new();
        let [owner, helper, own, plain, orphan] = std::array::from_fn(|_| ThreadId::new());
        let mut owner_file = with_worktree(thread(owner, project), "/wt/owner");
        owner_file.archived = true;
        let mut helper_file = sub_agent(thread(helper, project), owner);
        helper_file.updated_at = owner_file.updated_at + chrono::Duration::seconds(5);
        let mut own_file = sub_agent(with_worktree(thread(own, project), "/wt/own"), owner);
        if let Some(ThreadGitWorkspace::Worktree(worktree)) = own_file.git_workspace.as_mut() {
            worktree.workspace = Some("/wt/own/sub".into());
        }
        let mut orphan_file = thread(orphan, project);
        orphan_file.kind = ThreadKind::Orphan;
        orphan_file.git_workspace = owner_file.git_workspace.clone();
        let latest = helper_file.updated_at;
        let plain_updated = thread(plain, project);
        let catalog = build(vec![LoadedProject {
            id: project,
            workspace_root: "/repo/app".into(),
            threads: vec![
                owner_file,
                helper_file,
                own_file,
                plain_updated,
                orphan_file,
            ],
        }]);

        assert_eq!(catalog.roots.len(), 3);
        assert_eq!(
            catalog.roots["/wt/owner"],
            CatalogRoot {
                kind: RootKind::Worktree {
                    owner,
                    archived: true,
                    path: "/wt/owner".into()
                },
                projects: vec![project],
                latest_activity: Some(latest),
            }
        );
        // Keyed by the workspace the thread list shows; walked from the whole worktree.
        assert!(matches!(
            &catalog.roots["/wt/own/sub"].kind,
            RootKind::Worktree { owner: o, path, .. } if *o == own && path == &PathBuf::from("/wt/own")
        ));
        assert_eq!(
            catalog.roots["/repo/app"].kind,
            RootKind::Checkout {
                dir: "/repo/app".into()
            }
        );
        // The checkout's activity counts every thread of the project.
        assert!(catalog.roots["/repo/app"].latest_activity >= Some(latest));
        let place = |id| catalog.threads[&id].root.clone();
        assert_eq!(place(owner), "/wt/owner");
        assert_eq!(place(helper), "/wt/owner");
        assert_eq!(place(own), "/wt/own/sub");
        assert_eq!(place(plain), "/repo/app");
        assert!(!catalog.threads.contains_key(&orphan));
        assert!(
            catalog
                .threads
                .values()
                .all(|place| place.checkout == "/repo/app")
        );
    }

    #[test]
    fn projects_sharing_a_checkout_share_one_root() {
        let [first, second] = std::array::from_fn(|_| ProjectId::new());
        let catalog = build(
            [first, second]
                .map(|id| LoadedProject {
                    id,
                    workspace_root: "/repo".into(),
                    threads: Vec::new(),
                })
                .into(),
        );
        let mut expected = vec![first, second];
        expected.sort_by_key(|id| id.0);
        assert_eq!(catalog.roots.len(), 1);
        assert_eq!(catalog.roots["/repo"].projects, expected);
        assert_eq!(catalog.roots["/repo"].latest_activity, None);
    }

    #[tokio::test]
    #[traced_test]
    async fn an_unreadable_thread_file_skips_that_thread_and_logs_once() {
        let dir = tempfile::TempDir::new().unwrap();
        let store = PersistStore::new(dir.path().to_path_buf());
        let project = ProjectId::new();
        store
            .create_project(project, "tolerant", "/repo", "codex")
            .await
            .unwrap();
        let [good, bad] = std::array::from_fn(|_| ThreadId::new());
        store
            .save_thread(project, &with_worktree(thread(good, project), "/wt/good"))
            .await
            .unwrap();
        let mut bad_file = with_worktree(thread(bad, project), "/wt/bad");
        bad_file.version = 99;
        store.save_thread(project, &bad_file).await.unwrap();

        let mut loader = CatalogLoader::default();
        for _ in 0..3 {
            let catalog = loader.load(&store).await;
            let mut keys: Vec<_> = catalog.roots.keys().cloned().collect();
            keys.sort();
            assert_eq!(keys, ["/repo", "/wt/good"]);
            assert_eq!(catalog.incomplete_projects, HashSet::from([project]));
            assert!(!catalog.index_failed);
        }
        logs_assert(|lines| {
            match lines
                .iter()
                .filter(|line| line.contains("workspace_size_catalog_load_failed"))
                .count()
            {
                1 => Ok(()),
                count => Err(format!("{count} failure lines")),
            }
        });
        assert!(logs_contain(&bad.to_string()));

        bad_file.version = 1;
        store.save_thread(project, &bad_file).await.unwrap();
        let catalog = loader.load(&store).await;
        assert!(catalog.roots.contains_key("/wt/bad"));
        assert!(catalog.incomplete_projects.is_empty());
        assert!(logs_contain("workspace_size_catalog_load_recovered"));
    }

    /// The store quarantines a `thread.json` that does not parse on its first read; from then on
    /// the thread is simply gone, which is neither a failure nor a recovery.
    #[tokio::test]
    #[traced_test]
    async fn a_corrupt_thread_file_fails_once_then_drops_out_silently() {
        let dir = tempfile::TempDir::new().unwrap();
        let store = PersistStore::new(dir.path().to_path_buf());
        let project = ProjectId::new();
        store
            .create_project(project, "corrupt", "/repo", "codex")
            .await
            .unwrap();
        let corrupt = ThreadId::new();
        store
            .save_thread(
                project,
                &with_worktree(thread(corrupt, project), "/wt/corrupt"),
            )
            .await
            .unwrap();
        let path = dir
            .path()
            .join(format!("projects/{project}/threads/{corrupt}/thread.json"));
        assert!(path.exists(), "{}", path.display());
        std::fs::write(&path, "{ not json").unwrap();

        let mut loader = CatalogLoader::default();
        let first = loader.load(&store).await;
        assert_eq!(first.incomplete_projects, HashSet::from([project]));
        for _ in 0..2 {
            let catalog = loader.load(&store).await;
            assert!(catalog.incomplete_projects.is_empty());
            assert!(!catalog.roots.contains_key("/wt/corrupt"));
        }
        assert!(logs_contain("workspace_size_catalog_load_failed"));
        assert!(!logs_contain("workspace_size_catalog_load_recovered"));
    }
}
