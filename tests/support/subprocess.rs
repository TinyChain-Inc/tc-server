use std::fmt::Debug;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
use std::process::{Command, ExitStatus};

pub(crate) fn command(test_name: &str, timeout: Option<&str>) -> Command {
    let executable = std::env::current_exe().expect("test executable");
    #[cfg(unix)]
    let mut command = {
        let mut shell = if let Some(timeout) = timeout {
            let mut command = Command::new("timeout");
            command.args([timeout, "sh"]);
            command
        } else {
            Command::new("sh")
        };

        shell
            .args(["-c", "ulimit -c 0; exec \"$@\"", "test-probe"])
            .arg(executable);

        shell
    };

    #[cfg(not(unix))]
    let mut command = {
        let _ = timeout;
        Command::new(executable)
    };

    command.args(["--exact", test_name, "--nocapture"]);
    command
}

pub(crate) fn assert_aborted(status: ExitStatus, probe: impl Debug) {
    #[cfg(unix)]
    assert_eq!(status.signal(), Some(6), "{probe:?}");

    #[cfg(not(unix))]
    assert!(!status.success(), "{probe:?}: {status}");
}
