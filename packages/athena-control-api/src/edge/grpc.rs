use axum::{
    body::Body,
    http::{header::CONTENT_TYPE, Request, Response, StatusCode},
};
use base64::{engine::general_purpose::STANDARD, Engine as _};

pub(super) fn grpc_failure_response(
    request: &Request<Body>,
    error: crate::ApplicationError,
) -> Response<Body> {
    let status = crate::run_api::grpc_support::application_status(error);
    let mut headers = axum::http::HeaderMap::new();
    status
        .add_header(&mut headers)
        .expect("valid application gRPC status");
    let request_content_type = request
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("application/grpc");
    if request_content_type.starts_with("application/grpc-web") {
        let trailer_block = headers
            .iter()
            .map(|(name, value)| {
                format!(
                    "{}: {}\r\n",
                    name,
                    value.to_str().expect("encoded gRPC metadata")
                )
            })
            .collect::<String>();
        let trailer_bytes = trailer_block.as_bytes();
        let mut frame = Vec::with_capacity(5 + trailer_bytes.len());
        frame.push(0x80);
        frame.extend_from_slice(
            &u32::try_from(trailer_bytes.len())
                .expect("bounded gRPC status trailer")
                .to_be_bytes(),
        );
        frame.extend_from_slice(trailer_bytes);
        let body = if request_content_type.starts_with("application/grpc-web-text") {
            STANDARD.encode(frame).into_bytes()
        } else {
            frame
        };
        return Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, request_content_type)
            .body(Body::from(body))
            .expect("valid gRPC-Web error response");
    }

    let mut response = Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/grpc")
        .body(Body::empty())
        .expect("valid native gRPC error response");
    response.headers_mut().extend(headers);
    response
}
