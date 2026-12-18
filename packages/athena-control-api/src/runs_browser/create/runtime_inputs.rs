use std::collections::BTreeMap;

use athena_core_control::logical_value::{
    ArtifactRef, BlobRef, EncodedValue, EncodedValueBody, InlineBytes, LogicalValue, ObjectField,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
#[cfg(test)]
use serde_json::json;
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::run_api::{ApplicationError, RuntimeInput};

fn invalid(field: &str, message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_invalid("invalid_run_input", field, message)
}

fn object<'a>(value: &'a Value, field: &str) -> Result<&'a Map<String, Value>, ApplicationError> {
    value
        .as_object()
        .ok_or_else(|| invalid(field, format!("{field} must be an object")))
}

fn reject_unknown_fields(
    value: &Map<String, Value>,
    field: &str,
    allowed: &[&str],
) -> Result<(), ApplicationError> {
    if let Some(name) = value.keys().find(|name| !allowed.contains(&name.as_str())) {
        return Err(invalid(
            field,
            format!("{field} contains unsupported field {name:?}"),
        ));
    }
    Ok(())
}

fn required<'a>(
    value: &'a Map<String, Value>,
    name: &str,
    field: &str,
) -> Result<&'a Value, ApplicationError> {
    value
        .get(name)
        .ok_or_else(|| invalid(field, format!("{field}.{name} is required")))
}

fn optional_string(
    value: &Map<String, Value>,
    name: &str,
    field: &str,
) -> Result<Option<String>, ApplicationError> {
    value
        .get(name)
        .map(|value| {
            value
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| invalid(field, format!("{field}.{name} must be a string")))
        })
        .transpose()
}

fn decode_bytes(value: &Value, field: &str) -> Result<Vec<u8>, ApplicationError> {
    let text = value
        .as_str()
        .ok_or_else(|| invalid(field, format!("{field} must be base64 text")))?;
    let bytes = STANDARD
        .decode(text)
        .map_err(|_| invalid(field, format!("{field} must be canonical base64")))?;
    if STANDARD.encode(&bytes) != text {
        return Err(invalid(field, format!("{field} must be canonical base64")));
    }
    Ok(bytes)
}

fn decode_blob_ref(value: &Value, field: &str) -> Result<BlobRef, ApplicationError> {
    let value = object(value, field)?;
    reject_unknown_fields(
        value,
        field,
        &["blobId", "contentDigest", "sizeBytes", "mediaType", "codec"],
    )?;
    let text = |name| {
        required(value, name, field)?
            .as_str()
            .map(str::to_string)
            .ok_or_else(|| invalid(field, format!("{field}.{name} must be a string")))
    };
    let size_bytes = match value.get("sizeBytes") {
        None => 0,
        Some(Value::String(raw))
            if raw == "0"
                || (!raw.starts_with('0') && raw.bytes().all(|byte| byte.is_ascii_digit())) =>
        {
            raw.parse::<u64>()
                .map_err(|_| invalid(field, format!("{field}.sizeBytes must be a uint64")))?
        }
        _ => {
            return Err(invalid(
                field,
                format!("{field}.sizeBytes must be a canonical uint64 string"),
            ))
        }
    };
    Ok(BlobRef {
        blob_id: text("blobId")?,
        content_digest: text("contentDigest")?,
        size_bytes,
        media_type: optional_string(value, "mediaType", field)?,
        codec: optional_string(value, "codec", field)?,
    })
}

fn decode_inline_bytes(value: &Value, field: &str) -> Result<InlineBytes, ApplicationError> {
    let value = object(value, field)?;
    reject_unknown_fields(value, field, &["data", "mediaType"])?;
    Ok(InlineBytes {
        data: value
            .get("data")
            .map(|data| decode_bytes(data, &format!("{field}.data")))
            .transpose()?
            .unwrap_or_default(),
        media_type: optional_string(value, "mediaType", field)?,
    })
}

fn decode_encoded_value(value: &Value, field: &str) -> Result<EncodedValue, ApplicationError> {
    let value = object(value, field)?;
    reject_unknown_fields(
        value,
        field,
        &["codec", "inlineBytes", "blob", "mediaType", "schemaUri"],
    )?;
    let codec = required(value, "codec", field)?
        .as_str()
        .ok_or_else(|| invalid(field, format!("{field}.codec must be a string")))?
        .to_string();
    let body = match (value.get("inlineBytes"), value.get("blob")) {
        (Some(bytes), None) => {
            EncodedValueBody::InlineBytes(decode_bytes(bytes, &format!("{field}.inlineBytes"))?)
        }
        (None, Some(blob)) => {
            EncodedValueBody::Blob(decode_blob_ref(blob, &format!("{field}.blob"))?)
        }
        _ => {
            return Err(invalid(
                field,
                format!("{field} must select exactly one encoded body"),
            ))
        }
    };
    Ok(EncodedValue {
        codec,
        body,
        media_type: optional_string(value, "mediaType", field)?,
        schema_uri: optional_string(value, "schemaUri", field)?,
    })
}

fn decode_artifact_ref(value: &Value, field: &str) -> Result<LogicalValue, ApplicationError> {
    let value = object(value, field)?;
    reject_unknown_fields(
        value,
        field,
        &["artifactId", "name", "externalUri", "content"],
    )?;
    if value.contains_key("content") {
        return Err(invalid(
            field,
            format!(
                "{field} must reference the artifact by identity; caller-provided artifact content is not accepted"
            ),
        ));
    }
    let artifact_id = required(value, "artifactId", field)?
        .as_str()
        .ok_or_else(|| invalid(field, format!("{field}.artifactId must be a UUID")))?;
    let optional_string = |name: &str| -> Result<Option<String>, ApplicationError> {
        value
            .get(name)
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_string)
                    .ok_or_else(|| invalid(field, format!("{field}.{name} must be a string")))
            })
            .transpose()
    };
    Ok(LogicalValue::ArtifactRef(ArtifactRef {
        artifact_id: artifact_id.to_string(),
        name: optional_string("name")?,
        external_uri: optional_string("externalUri")?,
        content: None,
    }))
}

fn decode_logical_value(value: &Value, field: &str) -> Result<LogicalValue, ApplicationError> {
    const KINDS: [&str; 11] = [
        "nullValue",
        "boolValue",
        "stringValue",
        "integerDecimal",
        "floatValue",
        "inlineBytes",
        "blobRef",
        "artifactRef",
        "listValue",
        "objectValue",
        "encodedValue",
    ];

    let value = object(value, field)?;
    reject_unknown_fields(value, field, &KINDS)?;
    let selected = KINDS
        .iter()
        .filter_map(|name| value.get(*name).map(|value| (*name, value)))
        .collect::<Vec<_>>();
    let [(kind, selected)] = selected.as_slice() else {
        return Err(invalid(
            field,
            format!("{field} must select exactly one Value kind"),
        ));
    };

    let decoded = match *kind {
        "nullValue" => {
            let null = object(selected, &format!("{field}.nullValue"))?;
            reject_unknown_fields(null, &format!("{field}.nullValue"), &[])?;
            LogicalValue::Null
        }
        "boolValue" => LogicalValue::Bool(
            selected
                .as_bool()
                .ok_or_else(|| invalid(field, format!("{field}.boolValue must be a boolean")))?,
        ),
        "stringValue" => LogicalValue::String(
            selected
                .as_str()
                .ok_or_else(|| invalid(field, format!("{field}.stringValue must be a string")))?
                .to_string(),
        ),
        "integerDecimal" => LogicalValue::integer(
            selected
                .as_str()
                .ok_or_else(|| invalid(field, format!("{field}.integerDecimal must be a string")))?
                .to_string(),
        )
        .map_err(|message| invalid(field, message))?,
        "floatValue" => {
            let number = selected
                .as_f64()
                .filter(|value| value.is_finite())
                .ok_or_else(|| {
                    invalid(field, format!("{field}.floatValue must be a finite number"))
                })?;
            LogicalValue::Float(number)
        }
        "artifactRef" => decode_artifact_ref(selected, &format!("{field}.artifactRef"))?,
        "listValue" => {
            let list = object(selected, &format!("{field}.listValue"))?;
            reject_unknown_fields(list, &format!("{field}.listValue"), &["items"])?;
            let items = match list.get("items") {
                None => Vec::new(),
                Some(Value::Array(items)) => items
                    .iter()
                    .enumerate()
                    .map(|(index, value)| {
                        decode_logical_value(value, &format!("{field}.listValue.items[{index}]"))
                    })
                    .collect::<Result<_, _>>()?,
                Some(_) => {
                    return Err(invalid(
                        field,
                        format!("{field}.listValue.items must be an array"),
                    ))
                }
            };
            LogicalValue::List(items)
        }
        "objectValue" => {
            let object_value = object(selected, &format!("{field}.objectValue"))?;
            reject_unknown_fields(object_value, &format!("{field}.objectValue"), &["fields"])?;
            let fields = match object_value.get("fields") {
                None => Vec::new(),
                Some(Value::Array(fields)) => fields
                    .iter()
                    .enumerate()
                    .map(|(index, item)| {
                        let item_field = format!("{field}.objectValue.fields[{index}]");
                        let item = object(item, &item_field)?;
                        reject_unknown_fields(item, &item_field, &["name", "value"])?;
                        let name = required(item, "name", &item_field)?
                            .as_str()
                            .ok_or_else(|| {
                                invalid(&item_field, format!("{item_field}.name must be a string"))
                            })?
                            .to_string();
                        let value = decode_logical_value(
                            required(item, "value", &item_field)?,
                            &format!("{item_field}.value"),
                        )?;
                        Ok(ObjectField { name, value })
                    })
                    .collect::<Result<_, ApplicationError>>()?,
                Some(_) => {
                    return Err(invalid(
                        field,
                        format!("{field}.objectValue.fields must be an array"),
                    ))
                }
            };
            LogicalValue::object(fields).map_err(|message| invalid(field, message))?
        }
        "inlineBytes" => LogicalValue::InlineBytes(decode_inline_bytes(selected, field)?),
        "blobRef" => LogicalValue::BlobRef(decode_blob_ref(selected, field)?),
        "encodedValue" => LogicalValue::Encoded(decode_encoded_value(selected, field)?),
        _ => unreachable!("all accepted Value kinds are matched"),
    };
    Ok(decoded)
}

fn decode_runtime_input(value: &Value, field: &str) -> Result<RuntimeInput, ApplicationError> {
    const SOURCES: [&str; 4] = ["newValue", "executionOutputId", "list", "object"];

    let value = object(value, field)?;
    reject_unknown_fields(value, field, &SOURCES)?;
    let selected = SOURCES
        .iter()
        .filter_map(|name| value.get(*name).map(|value| (*name, value)))
        .collect::<Vec<_>>();
    let [(source, selected)] = selected.as_slice() else {
        return Err(invalid(
            field,
            format!("{field} must select exactly one RuntimeInput source"),
        ));
    };

    let input = match *source {
        "newValue" => {
            crate::run_api::new_run_input_value(decode_logical_value(selected, field)?, field)
        }
        "executionOutputId" => {
            let raw = selected.as_str().ok_or_else(|| {
                invalid(field, format!("{field}.executionOutputId must be a UUID"))
            })?;
            let id = Uuid::parse_str(raw)
                .map_err(|_| invalid(field, format!("{field}.executionOutputId must be a UUID")))?;
            Ok(RuntimeInput::ExistingExecutionOutput(id))
        }
        "list" => {
            let list = object(selected, &format!("{field}.list"))?;
            reject_unknown_fields(list, &format!("{field}.list"), &["items"])?;
            let items = match list.get("items") {
                None => Vec::new(),
                Some(Value::Array(items)) => items
                    .iter()
                    .enumerate()
                    .map(|(index, value)| {
                        decode_runtime_input(value, &format!("{field}.list.items[{index}]"))
                    })
                    .collect::<Result<_, _>>()?,
                Some(_) => {
                    return Err(invalid(
                        field,
                        format!("{field}.list.items must be an array"),
                    ))
                }
            };
            Ok(RuntimeInput::List(items))
        }
        "object" => {
            let object_value = object(selected, &format!("{field}.object"))?;
            reject_unknown_fields(object_value, &format!("{field}.object"), &["fields"])?;
            let raw_fields = match object_value.get("fields") {
                None => &[][..],
                Some(Value::Array(fields)) => fields,
                Some(_) => {
                    return Err(invalid(
                        field,
                        format!("{field}.object.fields must be an array"),
                    ))
                }
            };
            let mut fields = Vec::with_capacity(raw_fields.len());
            for (index, item) in raw_fields.iter().enumerate() {
                let item_field = format!("{field}.object.fields[{index}]");
                let item = object(item, &item_field)?;
                reject_unknown_fields(item, &item_field, &["name", "value"])?;
                let name = required(item, "name", &item_field)?
                    .as_str()
                    .ok_or_else(|| {
                        invalid(&item_field, format!("{item_field}.name must be a string"))
                    })?
                    .to_string();
                let value = decode_runtime_input(
                    required(item, "value", &item_field)?,
                    &format!("{item_field}.value"),
                )?;
                fields.push((name, value));
            }
            Ok(RuntimeInput::Object(fields))
        }
        _ => unreachable!("all accepted RuntimeInput sources are matched"),
    }?;
    input
        .validate(field)
        .map_err(|message| invalid(field, message))?;
    Ok(input)
}

/// Decode the RuntimeInput ProtoJSON map shared by browser and session tools. This is a transport adapter only: native launch semantics begin at
/// RuntimeInput, exactly as they do for the gRPC service.
pub(crate) fn decode_run_inputs(
    body: &Value,
) -> Result<BTreeMap<String, RuntimeInput>, ApplicationError> {
    let inputs = match body.get("inputs") {
        None => return Ok(BTreeMap::new()),
        Some(value) => object(value, "inputs"),
    }?;
    athena_core_control::logical_value::validate_named_values(
        inputs.keys().map(String::as_str),
        "inputs",
    )
    .map_err(|message| invalid("inputs", message))?;
    inputs
        .iter()
        .map(|(name, value)| {
            decode_runtime_input(value, &format!("inputs.{name}"))
                .map(|value| (name.clone(), value))
        })
        .collect::<Result<_, _>>()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_backed_proto_json_inputs_match_grpc_admission() {
        use athena_proto::execution::v1 as execution_pb;

        let upload_id = Uuid::new_v4();
        let digest = "a".repeat(64);
        let cases = [
            (
                json!({"inlineBytes": {"data": "AAEC", "mediaType": "application/octet-stream"}}),
                LogicalValue::InlineBytes(InlineBytes {
                    data: vec![0, 1, 2],
                    media_type: Some("application/octet-stream".into()),
                }),
            ),
            (
                json!({"encodedValue": {"codec": "bytes", "inlineBytes": "AwQ="}}),
                LogicalValue::Encoded(EncodedValue {
                    codec: "bytes".into(),
                    body: EncodedValueBody::InlineBytes(vec![3, 4]),
                    media_type: None,
                    schema_uri: None,
                }),
            ),
            (
                json!({"blobRef": {
                    "blobId": upload_id.to_string(),
                    "contentDigest": digest,
                    "sizeBytes": "3",
                    "codec": "bytes"
                }}),
                LogicalValue::BlobRef(BlobRef {
                    blob_id: upload_id.to_string(),
                    content_digest: digest,
                    size_bytes: 3,
                    media_type: None,
                    codec: Some("bytes".into()),
                }),
            ),
        ];
        for (json_value, logical) in cases {
            let browser = decode_runtime_input(&json!({"newValue": json_value}), "input")
                .expect("JSON input");
            let grpc = crate::workflow_contract::runtime_input(
                execution_pb::RuntimeInput {
                    source: Some(execution_pb::runtime_input::Source::NewValue(
                        crate::workflow_contract::encode_logical_value(&logical),
                    )),
                },
                "input",
            )
            .expect("gRPC input");
            let RuntimeInput::NewValue(grpc_value) = grpc else {
                panic!("expected new value")
            };
            assert_eq!(
                browser,
                crate::run_api::new_run_input_value(grpc_value, "input").unwrap()
            );
        }
    }

    #[test]
    fn byte_backed_proto_json_rejects_invalid_encodings_and_unowned_blobs() {
        for value in [
            json!({"inlineBytes": {"data": "!"}}),
            json!({"encodedValue": {"codec": "json", "inlineBytes": "e30=", "blob": {}}}),
            json!({"encodedValue": {"codec": "unknown", "inlineBytes": "e30="}}),
            json!({"blobRef": {"blobId": "sha256:abc", "contentDigest": "abc", "sizeBytes": "3"}}),
        ] {
            assert!(decode_runtime_input(&json!({"newValue": value}), "input").is_err());
        }
    }

    #[test]
    fn object_field_validation_matches_grpc_for_nested_inputs() {
        use athena_proto::execution::v1 as pb;

        for names in [
            vec![""],
            vec![" padded"],
            vec!["padded "],
            vec!["a\0b"],
            vec!["duplicate", "duplicate"],
            vec!["z", "a/b~c", "é"],
        ] {
            let fields = names
                .iter()
                .map(|name| pb::NamedRuntimeInput {
                    name: name.to_string(),
                    value: Some(pb::RuntimeInput {
                        source: Some(pb::runtime_input::Source::List(pb::RuntimeInputList {
                            items: vec![],
                        })),
                    }),
                })
                .collect();
            let grpc = crate::workflow_contract::runtime_input(
                pb::RuntimeInput {
                    source: Some(pb::runtime_input::Source::Object(pb::RuntimeInputObject {
                        fields,
                    })),
                },
                "input",
            );
            let json = json!({"object": {"fields": names.iter().map(|name| json!({
                "name": name, "value": {"list": {"items": []}},
            })).collect::<Vec<_>>()}});
            let browser = decode_runtime_input(&json, "input");
            assert_eq!(grpc.is_ok(), browser.is_ok(), "{names:?}");
            if names[0] == "z" {
                assert_eq!(grpc.unwrap(), browser.unwrap());
            } else {
                assert!(grpc.is_err(), "accepted {names:?}");
            }
        }
    }

    #[test]
    fn proto_json_decoder_preserves_integer_and_ordered_object_semantics() {
        let body = json!({
            "inputs": {
                "candidate": {
                    "newValue": {
                        "objectValue": {"fields": [
                            {"name": "z", "value": {"integerDecimal": "26"}},
                            {"name": "a", "value": {"stringValue": "value"}}
                        ]}
                    }
                }
            }
        });
        let decoded = decode_run_inputs(&body).expect("canonical input");
        let RuntimeInput::NewValue(LogicalValue::Object(fields)) = &decoded["candidate"] else {
            panic!("expected object new value")
        };
        assert_eq!(fields[0].name, "z");
        assert_eq!(fields[0].value, LogicalValue::Integer("26".to_string()));
        assert_eq!(fields[1].name, "a");
    }

    #[test]
    fn proto_json_decoder_rejects_aliases_duplicates_and_unknown_fields() {
        for value in [
            json!(26),
            json!({"kind": "new_value", "value": 26}),
            json!({"new_value": {"integer_decimal": "26"}}),
            json!({"newValue": {"integerDecimal": "26"}, "unknown": true}),
            json!({"newValue": {"integerDecimal": "026"}}),
            json!({"object": {"fields": [
                {"name": "x", "value": {"newValue": {"nullValue": {}}}},
                {"name": "x", "value": {"newValue": {"nullValue": {}}}}
            ]}}),
        ] {
            let body = json!({"inputs": {"candidate": value}});
            assert!(decode_run_inputs(&body).is_err(), "accepted {body}");
        }
    }

    #[test]
    fn nested_inputs_preserve_references_and_literal_marker_keys() {
        let output_id = Uuid::new_v4();
        let body = json!({"inputs": {
            "count": {"newValue": {"integerDecimal": "26"}},
            "nested": {"list": {"items": [
                {"executionOutputId": output_id},
                {"newValue": {"objectValue": {"fields": [
                    {"name": "__data_ref__", "value": {"boolValue": true}}
                ]}}}
            ]}}
        }});
        let decoded = decode_run_inputs(&body).expect("typed input lowering");
        assert_eq!(
            decoded["count"],
            RuntimeInput::NewValue(LogicalValue::Integer("26".into()))
        );
        let RuntimeInput::List(items) = &decoded["nested"] else {
            panic!("expected nested list")
        };
        assert_eq!(items[0], RuntimeInput::ExistingExecutionOutput(output_id));
        assert_eq!(
            items[1],
            RuntimeInput::NewValue(LogicalValue::Object(vec![ObjectField {
                name: "__data_ref__".into(),
                value: LogicalValue::Bool(true)
            }]))
        );
    }
}
