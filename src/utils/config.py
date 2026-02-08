"""
Configuration loader.

Reads a YAML config file and applies environment-variable overrides
for sensitive fields (access keys).
"""

import os
from pathlib import Path
from typing import Any

import yaml


def load_config(path: str | Path) -> dict[str, Any]:
    """Load configuration from a YAML file with env-var overrides.

    Environment variables take precedence over file values:
      - ``LAKEFS_ENDPOINT``       -> ``lakefs.endpoint``
      - ``LAKEFS_ACCESS_KEY_ID``  -> ``lakefs.access_key_id``
      - ``LAKEFS_SECRET_ACCESS_KEY`` -> ``lakefs.secret_access_key``

    Args:
        path: Path to the YAML configuration file.

    Returns:
        Merged configuration dict.
    """
    with open(path) as f:
        config: dict[str, Any] = yaml.safe_load(f)

    lakefs = config.setdefault("lakefs", {})
    lakefs["endpoint"] = os.environ.get("LAKEFS_ENDPOINT", lakefs.get("endpoint", ""))
    lakefs["access_key_id"] = os.environ.get(
        "LAKEFS_ACCESS_KEY_ID", lakefs.get("access_key_id", "")
    )
    lakefs["secret_access_key"] = os.environ.get(
        "LAKEFS_SECRET_ACCESS_KEY", lakefs.get("secret_access_key", "")
    )

    return config
