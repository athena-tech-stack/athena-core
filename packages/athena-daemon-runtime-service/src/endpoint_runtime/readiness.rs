//! A Pod is ready only while its admitted supervision stream is active.
use std::path::PathBuf;

pub(crate) struct ReadinessFile(Option<PathBuf>);

impl ReadinessFile {
    pub fn activate(enabled: bool) -> std::io::Result<Self> {
        let path = enabled
            .then(|| std::env::var_os("ATHENA_RUNNER_READY_FILE"))
            .flatten()
            .map(PathBuf::from);
        if let Some(path) = &path {
            std::fs::write(path, b"ready\n")?;
        }
        Ok(Self(path))
    }

    pub fn clear(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }

    pub fn clear_previous() -> std::io::Result<()> {
        if let Some(path) = std::env::var_os("ATHENA_RUNNER_READY_FILE") {
            match std::fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

impl Drop for ReadinessFile {
    fn drop(&mut self) {
        self.clear();
    }
}
