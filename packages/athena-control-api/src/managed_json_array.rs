//! Resume a JSON array at an exact byte boundary in immutable managed storage.
//! Only a bounded page (or one byte-bounded item) is decoded in a pass.
use super::managed_blob_read::ManagedJsonReadError;
use athena_core_control::logical_value::{BlobRef, LogicalValue};
use futures_util::StreamExt;
use uuid::Uuid;

pub(crate) struct ArrayItem {
    pub value: LogicalValue,
    pub next_offset: u64,
}
pub(crate) struct ArrayPage {
    pub items: Vec<ArrayItem>,
    pub next_offset: u64,
    pub complete: bool,
}

fn invalid(message: impl Into<String>) -> ManagedJsonReadError {
    ManagedJsonReadError::InvalidJson(message.into())
}

// A page may end before `limit` when the next item spans a range boundary.
// The next pass rereads only that uncommitted suffix, never earlier items.
fn parse_page(
    bytes: &[u8],
    start: u64,
    limit: usize,
    eof: bool,
) -> Result<Option<ArrayPage>, ManagedJsonReadError> {
    let mut position = 0;
    let whitespace = |position: &mut usize| {
        while bytes
            .get(*position)
            .is_some_and(|byte| matches!(byte, b' ' | b'\t' | b'\r' | b'\n'))
        {
            *position += 1;
        }
    };
    whitespace(&mut position);
    if start == 0 {
        match bytes.get(position) {
            Some(b'[') => position += 1,
            None if !eof => return Ok(None),
            _ => return Err(invalid("Map collection must be a JSON array")),
        }
        whitespace(&mut position);
        if bytes.get(position) == Some(&b']') {
            position += 1;
            whitespace(&mut position);
            if position != bytes.len() {
                return Err(invalid("Trailing data after map collection"));
            }
            if !eof {
                return Ok(None);
            }
            return Ok(Some(ArrayPage {
                items: vec![],
                next_offset: start + position as u64,
                complete: true,
            }));
        }
    }
    let mut items = Vec::new();
    loop {
        whitespace(&mut position);
        let mut values = serde_json::Deserializer::from_slice(&bytes[position..])
            .into_iter::<serde_json::Value>();
        let value = match values.next() {
            Some(Ok(value)) => value,
            None if !eof => break,
            Some(Err(error)) if error.is_eof() && !eof => break,
            Some(Err(error)) => return Err(invalid(error.to_string())),
            None => return Err(invalid("Map collection ended before its closing bracket")),
        };
        position += values.byte_offset();
        whitespace(&mut position);
        // Scalar numbers can end at a transport boundary. Commit an item only
        // after observing the array separator, so `1` + `23` remains `123`.
        let separator = match bytes.get(position) {
            Some(separator @ (b',' | b']')) => *separator,
            None if !eof => break,
            _ => {
                return Err(invalid(
                    "Map collection item is missing its array separator",
                ))
            }
        };
        position += 1;
        if separator == b']' {
            whitespace(&mut position);
            if position != bytes.len() {
                return Err(invalid("Trailing data after map collection"));
            }
            if !eof {
                break;
            }
        }
        items.push(ArrayItem {
            value: LogicalValue::from_exact_json(&value).map_err(invalid)?,
            next_offset: start + position as u64,
        });
        if separator == b']' || items.len() == limit {
            return Ok(Some(ArrayPage {
                next_offset: start + position as u64,
                items,
                complete: separator == b']',
            }));
        }
    }
    Ok(items
        .last()
        .map(|last| last.next_offset)
        .map(|next_offset| ArrayPage {
            items,
            next_offset,
            complete: false,
        }))
}

pub(crate) async fn read_page(
    data_plane: &crate::data_plane::DataPlaneState,
    lab_id: Uuid,
    blob: &BlobRef,
    offset: u64,
    limit: usize,
    max_bytes: usize,
) -> Result<ArrayPage, ManagedJsonReadError> {
    if limit == 0 || offset >= blob.size_bytes {
        return Err(invalid("Invalid map collection cursor"));
    }
    let key = athena_data_plane::managed_blob_key(&lab_id.to_string(), &blob.content_digest);
    let url = crate::data_plane::presigned_managed_internal_get_url(data_plane, &key, 300)
        .await
        .map_err(|error| match error {
            athena_data_plane::SigningError::Transient(message) => {
                ManagedJsonReadError::Transient(message)
            }
            error => ManagedJsonReadError::Unavailable(error.to_string()),
        })?;
    let mut bytes = Vec::new();
    loop {
        let start = offset + bytes.len() as u64;
        let length = (max_bytes.saturating_sub(bytes.len()) as u64)
            .min(64 * 1024)
            .min(blob.size_bytes - start);
        if length == 0 {
            return Err(ManagedJsonReadError::TooLarge);
        }
        let end = start + length - 1;
        let response = data_plane
            .managed_http_client()
            .get(&url)
            .header(reqwest::header::RANGE, format!("bytes={start}-{end}"))
            .send()
            .await
            .map_err(transport)?;
        if response.status() == reqwest::StatusCode::PARTIAL_CONTENT {
            let expected = format!("bytes {start}-{end}/{}", blob.size_bytes);
            if response
                .headers()
                .get(reqwest::header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                != Some(expected.as_str())
            {
                return Err(invalid(
                    "Managed array response does not match the requested range",
                ));
            }
        } else if !(response.status().is_success() && start == 0 && length == blob.size_bytes) {
            let message = format!("Managed array range read failed with {}", response.status());
            return Err(
                if crate::data_plane::http_error::is_transient_status(response.status()) {
                    ManagedJsonReadError::Transient(message)
                } else {
                    ManagedJsonReadError::Unavailable(message)
                },
            );
        }
        let mut stream = response.bytes_stream();
        let before = bytes.len();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(transport)?;
            if bytes.len() - before + chunk.len() > length as usize {
                return Err(ManagedJsonReadError::TooLarge);
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.len() - before != length as usize {
            return Err(invalid("Managed array range was truncated"));
        }
        if let Some(page) = parse_page(
            &bytes,
            offset,
            limit,
            offset + bytes.len() as u64 == blob.size_bytes,
        )? {
            return Ok(page);
        }
    }
}

fn transport(error: reqwest::Error) -> ManagedJsonReadError {
    let transient = crate::data_plane::http_error::is_transient_transport(&error);
    let message = error.without_url().to_string();
    if transient {
        ManagedJsonReadError::Transient(message)
    } else {
        ManagedJsonReadError::Unavailable(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_transport_boundary_preserves_json_item_order_and_scalar_tokens() {
        let values = serde_json::json!([123456789, "quotes\\\"[]{}", {"nested": [1, true, null]}, -12.5, "λ", []]);
        let bytes = serde_json::to_vec(&values).unwrap();
        for chunk_size in 1..bytes.len() {
            for page_size in 1..=8 {
                let mut offset = 0;
                let mut found = Vec::new();
                loop {
                    let mut length = chunk_size.min(bytes.len() - offset);
                    let page = loop {
                        if let Some(page) = parse_page(
                            &bytes[offset..offset + length],
                            offset as u64,
                            page_size,
                            offset + length == bytes.len(),
                        )
                        .unwrap()
                        {
                            break page;
                        }
                        length = (length + chunk_size).min(bytes.len() - offset);
                    };
                    assert!(page.items.len() <= page_size);
                    found.extend(
                        page.items
                            .iter()
                            .map(|item| item.value.to_exact_json().unwrap()),
                    );
                    assert!(page.next_offset > offset as u64);
                    offset = page.next_offset as usize;
                    if page.complete {
                        break;
                    }
                }
                assert_eq!(found, values.as_array().unwrap().clone());
            }
        }
    }

    #[test]
    fn malformed_arrays_do_not_seal_a_generation() {
        for bytes in [
            b"[1,]".as_slice(),
            b"[1",
            b"[",
            b"{}",
            b"[1]false",
            b"[1 2]",
            b"[null,",
            b"[NaN]",
        ] {
            let mut offset = 0;
            loop {
                match parse_page(&bytes[offset..], offset as u64, 1, true) {
                    Err(_) => break,
                    Ok(Some(page)) if !page.complete => {
                        offset = page.next_offset as usize;
                    }
                    _ => panic!("accepted malformed JSON: {:?}", bytes),
                }
            }
        }
        assert!(
            parse_page(b" [ ] \n", 0, 3, true)
                .unwrap()
                .unwrap()
                .complete
        );
    }

    fn blob(size: usize) -> BlobRef {
        BlobRef {
            blob_id: format!("sha256:{}", "ab".repeat(32)),
            content_digest: "ab".repeat(32),
            size_bytes: size as u64,
            media_type: Some("application/json".into()),
            codec: Some("json".into()),
        }
    }

    #[tokio::test]
    async fn range_pages_read_collections_larger_than_the_memory_budget() {
        use crate::managed_blob_read::tests::storage;
        use std::sync::atomic::Ordering;
        let values = (0..20_000).collect::<Vec<_>>();
        let bytes = serde_json::to_vec(&values).unwrap();
        let mut responses = Vec::new();
        let mut offset = 0;
        loop {
            let end = (offset + 1024).min(bytes.len());
            responses.push(format!("HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{}\r\n\r\n{}",
                end - offset, offset, end - 1, bytes.len(), std::str::from_utf8(&bytes[offset..end]).unwrap()));
            let page = parse_page(&bytes[offset..end], offset as u64, 64, end == bytes.len())
                .unwrap()
                .unwrap();
            offset = page.next_offset as usize;
            if page.complete {
                break;
            }
        }
        let server = storage(
            responses
                .iter()
                .map(|response| (response.as_str(), false))
                .collect(),
        )
        .await;
        let mut found = Vec::new();
        let mut offset = 0;
        loop {
            let page = read_page(
                &server.state,
                Uuid::nil(),
                &blob(bytes.len()),
                offset,
                64,
                1024,
            )
            .await
            .unwrap();
            assert!(page.items.len() <= 64);
            found.extend(
                page.items
                    .into_iter()
                    .map(|item| item.value.to_exact_json().unwrap()),
            );
            offset = page.next_offset;
            if page.complete {
                break;
            }
        }
        assert_eq!(
            serde_json::Value::Array(found),
            serde_json::to_value(values).unwrap()
        );
        assert_eq!(server.requests.load(Ordering::SeqCst), responses.len());
        assert_eq!(responses.len(), 313);
    }

    #[tokio::test]
    async fn a_single_item_still_obeys_the_byte_guard_and_ranges_are_verified() {
        use crate::managed_blob_read::tests::storage;
        let bytes = serde_json::to_vec(&vec!["x".repeat(2048)]).unwrap();
        let response = format!("HTTP/1.1 206 Partial Content\r\nContent-Length: 1024\r\nContent-Range: bytes 0-1023/{}\r\n\r\n{}",
            bytes.len(), std::str::from_utf8(&bytes[..1024]).unwrap());
        let server = storage(vec![(&response, false)]).await;
        assert!(matches!(
            read_page(&server.state, Uuid::nil(), &blob(bytes.len()), 0, 64, 1024).await,
            Err(ManagedJsonReadError::TooLarge)
        ));
        let server = storage(vec![("HTTP/1.1 206 Partial Content\r\nContent-Length: 3\r\nContent-Range: bytes 1-3/3\r\n\r\n[1]", false)]).await;
        assert!(matches!(
            read_page(&server.state, Uuid::nil(), &blob(3), 0, 64, 1024).await,
            Err(ManagedJsonReadError::InvalidJson(_))
        ));
    }
}
