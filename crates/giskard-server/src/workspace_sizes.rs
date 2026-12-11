//! Disk usage of each thread's workspace: every worktree, and every project's main checkout.
//!
//! Report-only: nothing here deletes, caps or blocks anything. The design, its requirements and
//! its milestones are in `docs/workspace-size-monitoring-plan.md`.

pub mod walk;
