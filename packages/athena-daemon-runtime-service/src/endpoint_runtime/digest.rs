use super::EndpointRuntimeError;

pub(super) fn hex_encode(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        encoded.push(DIGITS[(byte >> 4) as usize] as char);
        encoded.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    encoded
}

pub(super) fn hex_decode_32(value: &str) -> Result<[u8; 32], EndpointRuntimeError> {
    if value.len() != 64 {
        return Err(EndpointRuntimeError::Recovery(
            "journal digest is not SHA-256".to_owned(),
        ));
    }
    let mut bytes = [0_u8; 32];
    for (index, target) in bytes.iter_mut().enumerate() {
        let offset = index * 2;
        *target = u8::from_str_radix(&value[offset..offset + 2], 16).map_err(|_| {
            EndpointRuntimeError::Recovery("journal digest is not hexadecimal".to_owned())
        })?;
    }
    Ok(bytes)
}
