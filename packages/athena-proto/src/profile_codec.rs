//! Inspect binary profiles before Prost discards unknown fields.

use crate::run::v1::{CreateRunProfileRequest, ImportRunProfilesRequest, LaunchRunRequest};
use prost::{
    bytes::Buf,
    encoding::{check_wire_type, decode_key, decode_varint, skip_field, DecodeContext, WireType},
    DecodeError, Message, Name,
};
use prost_reflect::MessageDescriptor;
use std::any::TypeId;
use tonic::{
    codec::{Codec, DecodeBuf, Decoder, ProstCodec},
    Status,
};

#[derive(Default)]
pub(crate) struct ProfileCodec<T, U>(ProstCodec<T, U>);

impl<T: Message + Send + 'static, U: Name + Default + Send + 'static> Codec for ProfileCodec<T, U> {
    type Encode = T;
    type Decode = U;
    type Encoder = <ProstCodec<T, U> as Codec>::Encoder;
    type Decoder = Self;

    fn encoder(&mut self) -> Self::Encoder {
        self.0.encoder()
    }

    fn decoder(&mut self) -> Self::Decoder {
        Self(ProstCodec::default())
    }
}

impl<T: Message + Send + 'static, U: Name + Default + Send + 'static> Decoder
    for ProfileCodec<T, U>
{
    type Item = U;
    type Error = Status;

    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<U>, Status> {
        if let Some(field) = profile_field::<U>() {
            // Tonic exposes one contiguous, unframed message. Never validate only
            // a prefix if its buffer implementation changes.
            if buf.chunk().len() != buf.remaining() {
                return Err(Status::internal("incomplete profile request buffer"));
            }
            validate_profiles::<U>(buf.chunk(), field)
                .map_err(|err| Status::invalid_argument(err.to_string()))?;
        }
        self.0.decoder().decode(buf)
    }
}

fn profile_field<M: 'static>() -> Option<&'static str> {
    if TypeId::of::<M>() == TypeId::of::<LaunchRunRequest>() {
        Some("profile")
    } else if TypeId::of::<M>() == TypeId::of::<CreateRunProfileRequest>() {
        Some("spec")
    } else if TypeId::of::<M>() == TypeId::of::<ImportRunProfilesRequest>() {
        Some("profiles")
    } else {
        None
    }
}

fn validate_profiles<M: Name>(mut bytes: &[u8], name: &str) -> Result<(), DecodeError> {
    let field = crate::descriptor::<M>()
        .get_field_by_name(name)
        .expect("profile request must contain the declared field");
    let kind = field.kind();
    let descriptor = kind.as_message().expect("profile field must be a message");

    // Launch inputs can contain large binary values. Only inspect the profile subtree.
    while bytes.has_remaining() {
        let (tag, wire) = decode_key(&mut bytes)?;
        let ctx = DecodeContext::default();
        if tag == field.number() {
            reject_unknown_fields(descriptor.clone(), message_bytes(wire, &mut bytes)?)?;
        } else {
            skip_field(wire, tag, &mut bytes, ctx)?;
        }
    }
    Ok(())
}

fn message_bytes<'a>(wire: WireType, bytes: &mut &'a [u8]) -> Result<&'a [u8], DecodeError> {
    check_wire_type(WireType::LengthDelimited, wire)?;
    let len = decode_varint(bytes)?;
    if len > bytes.remaining() as u64 {
        return Err(DecodeError::new("buffer underflow"));
    }
    let (message, remaining) = bytes.split_at(len as usize);
    *bytes = remaining;
    Ok(message)
}

fn reject_unknown_fields(descriptor: MessageDescriptor, bytes: &[u8]) -> Result<(), DecodeError> {
    // Walk raw occurrences: merging first would erase replaced oneof arms or map entries.
    // An explicit stack also avoids recursing on untrusted input before Prost decodes it.
    let mut pending = vec![(descriptor, bytes)];
    while let Some((descriptor, mut bytes)) = pending.pop() {
        while bytes.has_remaining() {
            let (tag, wire) = decode_key(&mut bytes)?;
            let field = descriptor.get_field(tag).ok_or_else(|| {
                DecodeError::new(format!("unknown field {tag} in {}", descriptor.full_name()))
            })?;
            if let Some(child) = field.kind().as_message() {
                pending.push((child.clone(), message_bytes(wire, &mut bytes)?));
            } else {
                skip_field(wire, tag, &mut bytes, DecodeContext::default())?;
            }
        }
    }
    Ok(())
}
