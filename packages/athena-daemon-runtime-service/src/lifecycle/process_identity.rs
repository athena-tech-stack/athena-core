//! OS process birth identity and safe process-group signaling.

use std::io;

use nix::{
    sys::signal::{killpg, Signal},
    unistd::Pid,
};

use super::LifecycleError;

async fn validate_process_identity(
    pid: u32,
    expected_start: &str,
    expected_group: i32,
) -> Result<(), LifecycleError> {
    let actual_start = process_start_id(pid).await?;
    if actual_start != expected_start {
        return Err(LifecycleError::StaleIdentity(format!(
            "pid {pid} start identity changed"
        )));
    }
    let actual_group = process_group_id(pid).await?;
    if actual_group != expected_group {
        return Err(LifecycleError::StaleIdentity(format!(
            "pid {pid} process group changed"
        )));
    }
    Ok(())
}

pub(crate) async fn validate_process_identity_or_absent(
    pid: u32,
    expected_start: &str,
    expected_group: i32,
) -> Result<(), LifecycleError> {
    match validate_process_identity(pid, expected_start, expected_group).await {
        Ok(()) => Ok(()),
        Err(LifecycleError::StaleIdentity(_)) if !process_exists(pid).await => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(target_os = "linux")]
pub(crate) async fn process_start_id(pid: u32) -> Result<String, LifecycleError> {
    let stat = tokio::fs::read_to_string(format!("/proc/{pid}/stat"))
        .await
        .map_err(|_| LifecycleError::StaleIdentity(format!("pid {pid} no longer exists")))?;
    // `comm` is parenthesized and may itself contain spaces or `)`, so fields
    // after it are anchored from the final closing parenthesis. `starttime` is
    // field 22, or token 19 when field 3 (`state`) is token zero.
    let comm_end = stat.rfind(')').ok_or_else(|| {
        LifecycleError::StaleIdentity(format!("pid {pid} has an invalid proc stat"))
    })?;
    let start_ticks = stat[comm_end + 1..]
        .split_ascii_whitespace()
        .nth(19)
        .ok_or_else(|| LifecycleError::StaleIdentity(format!("pid {pid} has no start identity")))?;
    let boot_id = tokio::fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .await
        .map_err(LifecycleError::Io)?;
    Ok(format!("{}:{start_ticks}", boot_id.trim()))
}

#[cfg(target_os = "macos")]
pub(crate) async fn process_start_id(pid: u32) -> Result<String, LifecycleError> {
    let raw_pid = i32::try_from(pid)
        .map_err(|_| LifecycleError::StaleIdentity(format!("pid {pid} exceeds i32")))?;
    let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::uninit();
    let size =
        i32::try_from(std::mem::size_of::<libc::proc_bsdinfo>()).expect("proc_bsdinfo fits c_int");
    // SAFETY: `info` is writable for exactly `size` bytes and is initialized
    // only when libproc reports the complete PROC_PIDTBSDINFO record.
    let read = unsafe {
        libc::proc_pidinfo(
            raw_pid,
            libc::PROC_PIDTBSDINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        )
    };
    if read != size {
        return Err(LifecycleError::StaleIdentity(format!(
            "pid {pid} no longer exists"
        )));
    }
    // SAFETY: the exact structure size was returned above.
    let info = unsafe { info.assume_init() };
    if info.pbi_pid != pid {
        return Err(LifecycleError::StaleIdentity(format!(
            "pid {pid} returned a mismatched process record"
        )));
    }
    Ok(format!(
        "{}:{}",
        info.pbi_start_tvsec, info.pbi_start_tvusec
    ))
}

pub(crate) async fn process_group_id(pid: u32) -> Result<i32, LifecycleError> {
    let raw_pid = i32::try_from(pid)
        .map_err(|_| LifecycleError::StaleIdentity(format!("pid {pid} exceeds i32")))?;
    // SAFETY: `raw_pid` names the process whose group is being observed.
    let group = unsafe { libc::getpgid(raw_pid) };
    if group == -1 {
        return Err(LifecycleError::StaleIdentity(format!(
            "pid {pid} no longer exists"
        )));
    }
    Ok(group)
}

async fn process_exists(pid: u32) -> bool {
    let Ok(raw_pid) = i32::try_from(pid) else {
        return false;
    };
    // SAFETY: signal zero observes existence without delivering a signal.
    if unsafe { libc::kill(raw_pid, 0) } == 0 {
        return true;
    }
    io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

pub(crate) fn signal_process_group(group: i32, signal: Signal) -> Result<(), LifecycleError> {
    match killpg(Pid::from_raw(group), signal) {
        Ok(()) | Err(nix::errno::Errno::ESRCH) => Ok(()),
        Err(error) => Err(LifecycleError::Command(format!(
            "could not signal process group {group}: {error}"
        ))),
    }
}
