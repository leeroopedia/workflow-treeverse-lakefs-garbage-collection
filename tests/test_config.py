"""Tests for configuration loading."""

import os
import tempfile

import yaml

from src.utils.config import load_config


def test_load_config_from_file():
    """Config values are read from the YAML file."""
    data = {
        "lakefs": {
            "endpoint": "http://localhost:8000/api/v1",
            "access_key_id": "key123",
            "secret_access_key": "secret456",
        },
        "repository": "test-repo",
    }
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        yaml.dump(data, f)
        path = f.name

    try:
        # Clear env vars to ensure file values are used
        for var in ("LAKEFS_ENDPOINT", "LAKEFS_ACCESS_KEY_ID", "LAKEFS_SECRET_ACCESS_KEY"):
            os.environ.pop(var, None)

        config = load_config(path)
        assert config["lakefs"]["endpoint"] == "http://localhost:8000/api/v1"
        assert config["lakefs"]["access_key_id"] == "key123"
        assert config["repository"] == "test-repo"
    finally:
        os.unlink(path)


def test_env_vars_override_config():
    """Environment variables take precedence over YAML values."""
    data = {
        "lakefs": {
            "endpoint": "http://file-endpoint",
            "access_key_id": "file-key",
            "secret_access_key": "file-secret",
        }
    }
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        yaml.dump(data, f)
        path = f.name

    try:
        os.environ["LAKEFS_ENDPOINT"] = "http://env-endpoint"
        os.environ["LAKEFS_ACCESS_KEY_ID"] = "env-key"
        os.environ["LAKEFS_SECRET_ACCESS_KEY"] = "env-secret"

        config = load_config(path)
        assert config["lakefs"]["endpoint"] == "http://env-endpoint"
        assert config["lakefs"]["access_key_id"] == "env-key"
        assert config["lakefs"]["secret_access_key"] == "env-secret"
    finally:
        os.environ.pop("LAKEFS_ENDPOINT", None)
        os.environ.pop("LAKEFS_ACCESS_KEY_ID", None)
        os.environ.pop("LAKEFS_SECRET_ACCESS_KEY", None)
        os.unlink(path)
