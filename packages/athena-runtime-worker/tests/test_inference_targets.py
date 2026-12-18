from __future__ import annotations

import pytest

from athena_runtime_worker._pb import pb
from athena_runtime_worker.inference_targets import (
    ResolvedInferenceTarget,
    target_from_spec,
)


def _proto(**overrides) -> pb.InferenceTarget:
    values = {
        "route_id": "route-1",
        "adapter": pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
        "endpoint_url": "https://inference.example.test/v1/chat/completions?region=west",
        "model_key": "model-1",
        "auth_scheme": pb.INFERENCE_AUTH_SCHEME_BEARER,
        "ephemeral_credential": "short-lived-token",
        "auth_header_name": "",
    }
    values.update(overrides)
    return pb.InferenceTarget(**values)


def test_bearer_target_preserves_exact_url_model_and_assignment_credential() -> None:
    target = ResolvedInferenceTarget.from_proto(_proto())

    assert target.endpoint_url == ("https://inference.example.test/v1/chat/completions?region=west")
    assert target.model_key == "model-1"
    assert target.request_headers() == {
        "content-type": "application/json",
        "Authorization": "Bearer short-lived-token",
    }
    assert "short-lived-token" not in repr(target)


def test_none_and_named_header_auth_are_applied_without_provider_inference() -> None:
    no_auth = ResolvedInferenceTarget.from_proto(
        _proto(
            auth_scheme=pb.INFERENCE_AUTH_SCHEME_NONE,
            ephemeral_credential="",
        )
    )
    assert no_auth.request_headers() == {"content-type": "application/json"}

    header_auth = ResolvedInferenceTarget.from_proto(
        _proto(
            auth_scheme=pb.INFERENCE_AUTH_SCHEME_HEADER,
            auth_header_name="x-custom-key",
        )
    )
    assert header_auth.request_headers({"adapter-version": "1"}) == {
        "content-type": "application/json",
        "adapter-version": "1",
        "x-custom-key": "short-lived-token",
    }


@pytest.mark.parametrize(
    "target",
    [
        _proto(route_id=""),
        _proto(adapter=pb.INFERENCE_ADAPTER_UNSPECIFIED),
        _proto(endpoint_url="inference.example.test/v1"),
        _proto(endpoint_url="https://user:secret@inference.example.test/v1"),
        _proto(model_key=""),
        _proto(auth_scheme=pb.INFERENCE_AUTH_SCHEME_UNSPECIFIED),
        _proto(ephemeral_credential=""),
        _proto(auth_header_name="x-key"),
        _proto(
            auth_scheme=pb.INFERENCE_AUTH_SCHEME_HEADER,
            auth_header_name="not a header",
        ),
    ],
)
def test_incomplete_or_ambiguous_targets_fail_closed(target: pb.InferenceTarget) -> None:
    with pytest.raises(ValueError, match="inference_target"):
        ResolvedInferenceTarget.from_proto(target)


def test_spec_must_carry_the_typed_target() -> None:
    with pytest.raises(ValueError, match="missing inference_target"):
        target_from_spec(pb.ModelTurnSpec(), assignment="model-turn")

    spec = pb.ModelTurnSpec(inference_target=_proto())
    assert target_from_spec(spec, assignment="model-turn").route_id == "route-1"


def test_auth_cannot_overwrite_adapter_owned_headers() -> None:
    target = ResolvedInferenceTarget.from_proto(
        _proto(
            auth_scheme=pb.INFERENCE_AUTH_SCHEME_HEADER,
            auth_header_name="anthropic-version",
        )
    )
    with pytest.raises(ValueError, match="conflicts"):
        target.request_headers({"Anthropic-Version": "2023-06-01"})
