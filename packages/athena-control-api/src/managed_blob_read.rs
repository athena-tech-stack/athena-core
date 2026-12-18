//! Bounded control-server reads from the managed blob store.
//!
//! Managed object identity stays in the data plane. Callers supply an already
//! authorized lab/content identity and receive only the decoded logical JSON
//! document or a typed read failure.

use futures_util::StreamExt;
use serde_json::Value;
use uuid::Uuid;

use crate::data_plane::DataPlaneState;

#[derive(Debug, thiserror::Error)]
pub(crate) enum ManagedJsonReadError {
    #[error("JSON value exceeds the remaining byte budget")]
    TooLarge,
    #[error("{0}")]
    Unavailable(String),
    #[error("{0}")]
    Transient(String),
    #[error("{0}")]
    InvalidJson(String),
}

/// A single allowance for all JSON content materialized by one operation.
pub(crate) struct JsonByteBudget {
    remaining: usize,
}

impl JsonByteBudget {
    pub(crate) fn new(limit: usize) -> Self {
        Self { remaining: limit }
    }
    pub(crate) fn remaining(&self) -> usize {
        self.remaining
    }
    pub(crate) fn charge(&mut self, bytes: usize) -> Result<(), ManagedJsonReadError> {
        self.remaining = self
            .remaining
            .checked_sub(bytes)
            .ok_or(ManagedJsonReadError::TooLarge)?;
        Ok(())
    }

    /// Count JSON escaping/framing without allocating another serialized copy.
    pub(crate) fn charge_json<T: serde::Serialize + ?Sized>(
        &mut self,
        value: &T,
    ) -> Result<(), ManagedJsonReadError> {
        struct Counter<'a>(&'a mut JsonByteBudget);
        impl std::io::Write for Counter<'_> {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.charge(bytes.len()).map_err(std::io::Error::other)?;
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        serde_json::to_writer(Counter(self), value).map_err(|error| {
            if error.is_io() {
                ManagedJsonReadError::TooLarge
            } else {
                ManagedJsonReadError::InvalidJson(error.to_string())
            }
        })
    }
}

/// Read one managed JSON document without ever buffering beyond `max_bytes`.
pub(crate) async fn read_managed_json_bounded(
    data_plane: &DataPlaneState,
    lab_id: Uuid,
    content_hash: &str,
    declared_size_bytes: Option<u64>,
    max_bytes: usize,
) -> Result<Value, ManagedJsonReadError> {
    read_managed_json_with_budget(
        data_plane,
        lab_id,
        content_hash,
        declared_size_bytes,
        &mut JsonByteBudget::new(max_bytes),
    )
    .await
}

pub(crate) async fn read_managed_json_with_budget(
    data_plane: &DataPlaneState,
    lab_id: Uuid,
    content_hash: &str,
    declared_size_bytes: Option<u64>,
    budget: &mut JsonByteBudget,
) -> Result<Value, ManagedJsonReadError> {
    if declared_size_bytes.is_some_and(|size| size > budget.remaining() as u64) {
        return Err(ManagedJsonReadError::TooLarge);
    }

    let blob_key = athena_data_plane::managed_blob_key(&lab_id.to_string(), content_hash);
    let url = crate::data_plane::presigned_managed_internal_get_url(data_plane, &blob_key, 300)
        .await
        .map_err(|error| match error {
            athena_data_plane::SigningError::Transient(message) => {
                ManagedJsonReadError::Transient(message)
            }
            error => ManagedJsonReadError::Unavailable(error.to_string()),
        })?;
    let response = data_plane
        .managed_http_client()
        .get(&url)
        .send()
        .await
        .map_err(classify_transport_error)?;
    if !response.status().is_success() {
        let message = format!("managed blob read failed with {}", response.status());
        return Err(
            if crate::data_plane::http_error::is_transient_status(response.status()) {
                ManagedJsonReadError::Transient(message)
            } else {
                ManagedJsonReadError::Unavailable(message)
            },
        );
    }
    if response
        .content_length()
        .is_some_and(|size| size > budget.remaining() as u64)
    {
        return Err(ManagedJsonReadError::TooLarge);
    }

    let mut raw = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(classify_transport_error)?;
        budget.charge(chunk.len())?;
        raw.extend_from_slice(&chunk);
    }

    let value: Value = serde_json::from_slice(&raw)
        .map_err(|error| ManagedJsonReadError::InvalidJson(error.to_string()))?;
    // Raw bytes have already been charged. Give the counting writer that
    // credit, then charge only serialized growth. Never refund whitespace or
    // other downloaded bytes that disappear when JSON is parsed.
    let mut serialized_budget = JsonByteBudget::new(raw.len() + budget.remaining());
    drop(raw);
    serialized_budget.charge_json(&value)?;
    let additional_bytes = budget
        .remaining()
        .saturating_sub(serialized_budget.remaining());
    budget.charge(additional_bytes)?;
    Ok(value)
}

fn classify_transport_error(error: reqwest::Error) -> ManagedJsonReadError {
    let transient = crate::data_plane::http_error::is_transient_transport(&error);
    let message = error.without_url().to_string();
    if transient {
        ManagedJsonReadError::Transient(message)
    } else {
        ManagedJsonReadError::Unavailable(message)
    }
}

#[cfg(test)]
pub(crate) mod tests;
