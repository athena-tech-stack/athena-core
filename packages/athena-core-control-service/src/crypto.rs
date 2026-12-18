//! Credential encryption with a current key and an optional previous key.
//!
//! New values always use the current key. During an operator-managed key
//! rotation, reads may also use a previous key until all stored values have
//! been rewritten with the current key.

#[derive(Debug, thiserror::Error)]
pub enum CredentialCryptoError {
    #[error("invalid credential encryption key")]
    InvalidKey,
    #[error("failed to decrypt credential value")]
    DecryptFailed,
}

/// Encrypts with the current key and decrypts with current-then-previous.
pub struct CredentialCipher {
    current: fernet::Fernet,
    previous: Option<fernet::Fernet>,
}

impl CredentialCipher {
    pub fn from_keys(
        current_key: &str,
        previous_key: Option<&str>,
    ) -> Result<Self, CredentialCryptoError> {
        let current =
            fernet::Fernet::new(current_key.trim()).ok_or(CredentialCryptoError::InvalidKey)?;
        let previous = previous_key
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| fernet::Fernet::new(value).ok_or(CredentialCryptoError::InvalidKey))
            .transpose()?;
        Ok(Self { current, previous })
    }

    pub fn encrypt(&self, value: &str) -> String {
        self.current.encrypt(value.as_bytes())
    }

    pub fn decrypt(&self, token: &str) -> Result<String, CredentialCryptoError> {
        let plaintext = self
            .current
            .decrypt(token)
            .or_else(|_| match &self.previous {
                Some(previous) => previous.decrypt(token),
                None => Err(fernet::DecryptionError),
            })
            .map_err(|_| CredentialCryptoError::DecryptFailed)?;
        String::from_utf8(plaintext).map_err(|_| CredentialCryptoError::DecryptFailed)
    }

    pub fn has_previous_key(&self) -> bool {
        self.previous.is_some()
    }

    /// Returns a current-key ciphertext when `token` still uses the previous
    /// key, or `None` when it already uses the current key.
    pub fn reencrypt_if_previous(
        &self,
        token: &str,
    ) -> Result<Option<String>, CredentialCryptoError> {
        match self.current.decrypt(token) {
            Ok(plaintext) => {
                String::from_utf8(plaintext).map_err(|_| CredentialCryptoError::DecryptFailed)?;
                Ok(None)
            }
            Err(_) => {
                let plaintext = self
                    .previous
                    .as_ref()
                    .ok_or(CredentialCryptoError::DecryptFailed)?
                    .decrypt(token)
                    .map_err(|_| CredentialCryptoError::DecryptFailed)?;
                let plaintext = String::from_utf8(plaintext)
                    .map_err(|_| CredentialCryptoError::DecryptFailed)?;
                Ok(Some(self.encrypt(&plaintext)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_key_encrypts_and_decrypts() {
        let key = fernet::Fernet::generate_key();
        let cipher = CredentialCipher::from_keys(&key, None).expect("cipher");
        let round = cipher.encrypt("round-trip");
        assert_eq!(cipher.decrypt(&round).expect("round"), "round-trip");
    }

    #[test]
    fn rotation_decrypts_previous_key_ciphertext() {
        let current = fernet::Fernet::generate_key();
        let previous = "qCR0GKtMeEeXPcokWuiX8p54hyiBl23tPHEzubXmmks=";
        let cipher =
            CredentialCipher::from_keys(&current, Some(previous)).expect("rotation cipher");
        let previous_ciphertext = "gAAAAABqTGp3xh8uVGfG8DWvM3jilPa1foMFH35i5zw7D7Om_FW7_4iS5afZoTsBm-uiKttlIPWT8NhFg_bxxUkLpzVb1QOKuw==";
        assert_eq!(
            cipher
                .decrypt(previous_ciphertext)
                .expect("previous-key decrypt"),
            "rotated-secret"
        );
        // New writes use the CURRENT key: previous-only cipher cannot read them.
        let fresh = cipher.encrypt("fresh");
        let previous_only = fernet::Fernet::new(previous).unwrap();
        assert!(previous_only.decrypt(&fresh).is_err());
    }

    #[test]
    fn rotation_rewrites_only_previous_key_ciphertext() {
        let current = fernet::Fernet::generate_key();
        let previous = fernet::Fernet::generate_key();
        let cipher = CredentialCipher::from_keys(&current, Some(&previous)).expect("cipher");
        let previous_cipher = fernet::Fernet::new(&previous).expect("previous key");

        let old = previous_cipher.encrypt(b"old secret");
        let rotated = cipher
            .reencrypt_if_previous(&old)
            .expect("rotate")
            .expect("previous-key ciphertext");
        assert_eq!(
            cipher.decrypt(&rotated).expect("current decrypt"),
            "old secret"
        );

        let current_value = cipher.encrypt("current secret");
        assert_eq!(
            cipher
                .reencrypt_if_previous(&current_value)
                .expect("inspect"),
            None
        );
    }

    #[test]
    fn invalid_current_or_previous_key_fails() {
        let valid = fernet::Fernet::generate_key();
        assert!(matches!(
            CredentialCipher::from_keys("invalid", None),
            Err(CredentialCryptoError::InvalidKey)
        ));
        assert!(matches!(
            CredentialCipher::from_keys(&valid, Some("invalid")),
            Err(CredentialCryptoError::InvalidKey)
        ));
    }
}
