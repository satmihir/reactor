use std::path::Path;
use std::process::Command;

/// Add makes a worktree at `path` on a new branch `branch` started from `base` in `repo`.
pub(crate) fn add(repo: &Path, base: &str, branch: &str, path: &Path) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("make {}: {e}", parent.display()))?;
    }
    // No tracking: the branch is the session's own, not a copy of its base.
    git(
        repo,
        &[
            "worktree",
            "add",
            "--quiet",
            "--no-track",
            "-b",
            branch,
            &path.to_string_lossy(),
            base,
        ],
    )
}

/// Remove deletes the worktree at `path`, keeping its branch and the commits on it.
pub(crate) fn remove(repo: &Path, path: &Path) -> Result<(), String> {
    git(
        repo,
        &["worktree", "remove", "--force", &path.to_string_lossy()],
    )
}

fn git(repo: &Path, args: &[&str]) -> Result<(), String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .output()
        .map_err(|e| format!("run git: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "git {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(())
}

/// Delete_branch deletes a branch, for one reactor made and nothing was done on.
pub(crate) fn delete_branch(repo: &Path, branch: &str) -> Result<(), String> {
    git(repo, &["branch", "-D", branch])
}
