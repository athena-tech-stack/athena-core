use std::{io, os::fd::RawFd};

const PROCESS_START_GATE_FD: i32 = 3;

pub(super) fn configure_process_child(
    child_gate_fd: RawFd,
    daemon_pid: u32,
    tty_slave_fd: Option<RawFd>,
) -> io::Result<()> {
    if let Some(tty_slave_fd) = tty_slave_fd {
        // SAFETY: this callback runs in the freshly forked child immediately
        // before exec. The supplied descriptor is the child's PTY slave.
        if unsafe { libc::setsid() } == -1 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: TIOCSCTTY consumes no userspace pointer for this request.
        if unsafe { libc::ioctl(tty_slave_fd, libc::c_ulong::from(libc::TIOCSCTTY), 0) } == -1 {
            return Err(io::Error::last_os_error());
        }
    } else {
        // SAFETY: zero selects the current child and creates a group led by it.
        if unsafe { libc::setpgid(0, 0) } == -1 {
            return Err(io::Error::last_os_error());
        }
    }

    #[cfg(target_os = "linux")]
    {
        let daemon_pid =
            i32::try_from(daemon_pid).map_err(|_| io::Error::other("daemon pid exceeds i32"))?;
        // SAFETY: these process-control syscalls have no pointer arguments.
        if unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) } == -1 {
            return Err(io::Error::last_os_error());
        }
        if unsafe { libc::getppid() } != daemon_pid {
            return Err(io::Error::other(
                "daemon exited before the child armed its parent-death signal",
            ));
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = daemon_pid;

    if child_gate_fd != PROCESS_START_GATE_FD {
        // SAFETY: both descriptors are valid in the child. dup2 clears
        // FD_CLOEXEC on the new descriptor so the launch wrapper can read it.
        if unsafe { libc::dup2(child_gate_fd, PROCESS_START_GATE_FD) } == -1 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: dup2 above established independent ownership at fd 3.
        unsafe { libc::close(child_gate_fd) };
    } else {
        // UnixStream descriptors are close-on-exec. When the source already is
        // fd 3, clear that bit explicitly rather than dup2'ing it onto itself.
        // SAFETY: fd 3 is the valid child gate descriptor in this branch.
        let flags = unsafe { libc::fcntl(PROCESS_START_GATE_FD, libc::F_GETFD) };
        if flags == -1
            || unsafe {
                libc::fcntl(
                    PROCESS_START_GATE_FD,
                    libc::F_SETFD,
                    flags & !libc::FD_CLOEXEC,
                )
            } == -1
        {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}
