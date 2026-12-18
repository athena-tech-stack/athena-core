"""Tests for SDK types."""

from uuid import uuid4

import pytest

from athena.types import ArtifactRef, ConfigRef


class TestArtifactRef:
    """Tests for ArtifactRef."""

    def test_create_artifact_ref(self) -> None:
        """Test creating an ArtifactRef."""
        artifact_id = uuid4()
        ref = ArtifactRef(
            artifact_id=artifact_id,
            name="checkpoint.pt",
        )

        assert ref.artifact_id == artifact_id
        assert ref.name == "checkpoint.pt"

    def test_artifact_ref_is_frozen(self) -> None:
        """Test that ArtifactRef is immutable."""
        from pydantic import ValidationError

        ref = ArtifactRef(artifact_id=uuid4())

        with pytest.raises(ValidationError):  # Pydantic v2 raises ValidationError for frozen model
            ref.artifact_id = uuid4()  # type: ignore

    def test_artifact_ref_str(self) -> None:
        """Test ArtifactRef string representation."""
        artifact_id = uuid4()
        ref = ArtifactRef(artifact_id=artifact_id)

        assert str(artifact_id) in str(ref)


class TestConfigRef:
    """Tests for ConfigRef."""

    def test_config_ref(self) -> None:
        """Test creating an explicit Hydra config ref."""
        config_ref = ConfigRef(search_path="conf/blocks", config_name="train")

        assert config_ref.search_path == "conf/blocks"
        assert config_ref.config_name == "train"
