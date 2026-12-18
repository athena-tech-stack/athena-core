//! Stable, non-secret identity for this Athena installation.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::Path,
};

use uuid::Uuid;

pub fn load_or_create_machine_id(athena_home: &Path) -> io::Result<String> {
    fs::create_dir_all(athena_home)?;
    fs::set_permissions(athena_home, fs::Permissions::from_mode(0o700))?;
    let path = athena_home.join("machine-id");
    match fs::read_to_string(&path) {
        Ok(value) => {
            let parsed = Uuid::parse_str(value.trim()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "Athena machine-id is malformed")
            })?;
            Ok(parsed.to_string())
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let value = Uuid::new_v4().to_string();
            let temporary = athena_home.join(format!(".machine-id.{}.tmp", Uuid::new_v4()));
            let result = (|| -> io::Result<()> {
                let mut file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&temporary)?;
                file.write_all(value.as_bytes())?;
                file.write_all(b"\n")?;
                file.sync_all()?;
                match fs::rename(&temporary, &path) {
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                        fs::remove_file(&temporary)?;
                        return Ok(());
                    }
                    Err(error) => return Err(error),
                }
                fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
                File::open(athena_home)?.sync_all()
            })();
            if result.is_err() {
                let _ = fs::remove_file(&temporary);
            }
            result?;
            let stored = fs::read_to_string(&path)?;
            let parsed = Uuid::parse_str(stored.trim()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "Athena machine-id is malformed")
            })?;
            Ok(parsed.to_string())
        }
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn machine_identity_is_private_and_stable() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let first = load_or_create_machine_id(directory.path()).expect("create");
        assert_eq!(
            load_or_create_machine_id(directory.path()).expect("load"),
            first
        );
        assert!(Uuid::parse_str(&first).is_ok());
        let mode = fs::metadata(directory.path().join("machine-id"))
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }
}
