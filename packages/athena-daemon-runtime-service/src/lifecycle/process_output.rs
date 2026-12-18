use std::{io, io::Read, os::fd::AsRawFd, process::ExitStatus};

use tokio::{io::AsyncReadExt, net::UnixStream};

use super::{wait_for_child, LifecycleError};

use crate::attempt_diagnostics::LogTail;

pub(super) struct ProcessChild {
    pub pid: u32,
    pub stderr: UnixStream,
}

#[derive(Debug)]
pub struct ProcessExit {
    pub status: ExitStatus,
    pub stderr: String,
    pub collection_error: Option<String>,
}

impl ProcessChild {
    pub(super) async fn wait(mut self, secrets: &[String]) -> Result<ProcessExit, LifecycleError> {
        let exit = wait_for_child(self.pid);
        tokio::pin!(exit);
        let mut tail = LogTail::default();
        let mut collection_error = None;
        let mut buffer = [0; 8192];
        let mut closed = false;
        let status = loop {
            tokio::select! {
                biased;
                status = &mut exit => break status?,
                read = self.stderr.read(&mut buffer), if !closed => {
                    match read {
                        Ok(count) => { closed = count == 0; tail.push(&buffer[..count], secrets); }
                        Err(error) => { collection_error = Some(error.to_string()); closed = true; }
                    }
                }
            }
        };
        // Read the bytes queued at exit directly, even if Tokio has not yet
        // observed their readiness. Snapshot the amount so descendants holding
        // stderr open or continuing to write cannot delay exit reporting.
        let drain = (|| -> io::Result<()> {
            let mut reader = self.stderr.into_std()?;
            let mut pending: libc::c_int = 0;
            // SAFETY: the descriptor is owned and pending is a writable integer.
            if unsafe { libc::ioctl(reader.as_raw_fd(), libc::FIONREAD, &mut pending) } == -1 {
                return Err(io::Error::last_os_error());
            }
            let mut pending = pending.max(0) as usize;
            while pending > 0 {
                let limit = pending.min(buffer.len());
                match reader.read(&mut buffer[..limit]) {
                    Ok(0) => break,
                    Ok(count) => {
                        tail.push(&buffer[..count], secrets);
                        pending -= count;
                    }
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                    Err(error) => return Err(error),
                }
            }
            Ok(())
        })();
        if let Err(error) = drain {
            collection_error = Some(error.to_string());
        }
        Ok(ProcessExit {
            status,
            stderr: tail.finish(secrets),
            collection_error,
        })
    }
}
