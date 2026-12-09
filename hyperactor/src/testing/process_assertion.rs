/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::future::Future;
use std::process::Command;
use std::process::ExitStatus;
use std::time::Duration;

const CHILD_TEST: &str = "HYPERACTOR_TERMINATION_TEST_CHILD";

/// How long [`assert_termination_within`] waits for a child it killed to
/// exit.
const KILL_DEADLINE: Duration = Duration::from_secs(10);

/// Re-run the current libtest test in a fresh process and verify its exit code.
///
/// The child executes `f` with its own Tokio runtime. Forking an existing runtime
/// would inherit invalid I/O driver state on macOS. Call this once per test;
/// setup before this call is repeated in the child process.
/// Returning from `f` instead of terminating the process fails the assertion.
pub async fn assert_termination<F, Fut>(f: F, expected_code: i32) -> anyhow::Result<()>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = ()>,
{
    let status = child_command(f, expected_code).await?.status()?;
    check_exit_code(status, expected_code)
}

/// Like [`assert_termination`], but if the child hasn't exited within
/// `deadline`, kill it, wait up to ten seconds for it to exit, and fail.
pub async fn assert_termination_within<F, Fut>(
    deadline: Duration,
    f: F,
    expected_code: i32,
) -> anyhow::Result<()>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = ()>,
{
    let mut child = tokio::process::Command::from(child_command(f, expected_code).await?)
        .kill_on_drop(true)
        .spawn()?;
    match tokio::time::timeout(deadline, child.wait()).await {
        Ok(status) => check_exit_code(status?, expected_code),
        Err(_) => {
            tokio::time::timeout(KILL_DEADLINE, child.kill())
                .await
                .map_err(|_| {
                    anyhow::anyhow!(
                        "the child did not exit within {deadline:?}, nor within {KILL_DEADLINE:?} of being killed"
                    )
                })??;
            anyhow::bail!("the child did not exit within {deadline:?}, so it was killed")
        }
    }
}

/// In the child, run `f`, which must exit the process. In the parent,
/// return the command that re-runs the current test as the child.
async fn child_command<F, Fut>(f: F, expected_code: i32) -> anyhow::Result<Command>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = ()>,
{
    let thread = std::thread::current();
    let test_name = thread
        .name()
        .ok_or_else(|| anyhow::anyhow!("termination assertion requires a named libtest thread"))?;
    if std::env::var(CHILD_TEST).ok().as_deref() == Some(test_name) {
        f().await;
        eprintln!("termination callback returned without exiting");
        std::process::exit(if expected_code == 0 { 1 } else { 0 });
    }

    let mut command = Command::new(std::env::current_exe()?);
    command
        .args(["--exact", test_name, "--nocapture"])
        .env(CHILD_TEST, test_name);
    Ok(command)
}

fn check_exit_code(status: ExitStatus, expected_code: i32) -> anyhow::Result<()> {
    anyhow::ensure!(
        status.code() == Some(expected_code),
        "expected exit code {expected_code}, got {status}"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_return_without_termination_is_rejected() {
        let result = assert_termination(|| async {}, 0).await;
        if std::env::var(CHILD_TEST).is_err() {
            assert!(result.is_err());
        }
    }

    #[tokio::test]
    async fn test_explicit_zero_exit_succeeds() {
        assert_termination(|| async { std::process::exit(0) }, 0)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_exit_within_deadline_succeeds() {
        // libtest never exits 17, so this passes only if the child ran `f`.
        assert_termination_within(
            Duration::from_secs(60),
            || async { std::process::exit(17) },
            17,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_child_past_deadline_fails() {
        // The outer limit also bounds the child, which runs this test too.
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            assert_termination_within(Duration::from_millis(500), std::future::pending::<()>, 0),
        )
        .await
        .expect("the parent stopped waiting at the deadline");
        let err = result.expect_err("a child that never exits fails the assertion");
        assert!(
            err.to_string().contains("did not exit within"),
            "unexpected error: {err}"
        );
    }
}
