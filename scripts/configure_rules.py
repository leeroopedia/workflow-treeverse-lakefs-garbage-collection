#!/usr/bin/env python3
"""
Configure or inspect GC retention rules for a lakeFS repository.

Usage:
    # Set rules from config
    python scripts/configure_rules.py --config config/default.yaml

    # View current rules
    python scripts/configure_rules.py --config config/default.yaml --show

    # Delete rules
    python scripts/configure_rules.py --config config/default.yaml --delete

Environment variables (override config file):
    LAKEFS_ENDPOINT           lakeFS API endpoint
    LAKEFS_ACCESS_KEY_ID      lakeFS access key
    LAKEFS_SECRET_ACCESS_KEY  lakeFS secret key
"""

import argparse
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.client.lakefs_client import LakeFSClient
from src.utils.config import load_config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=str,
        default="config/default.yaml",
        help="Path to YAML configuration file",
    )
    parser.add_argument(
        "--repository", type=str, default=None, help="Override repository name"
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--show", action="store_true", help="Display current GC rules"
    )
    group.add_argument(
        "--delete", action="store_true", help="Delete GC rules"
    )
    args = parser.parse_args()

    config = load_config(args.config)
    lakefs_cfg = config["lakefs"]
    repository = args.repository or config.get("repository", "")

    client = LakeFSClient(
        endpoint=lakefs_cfg["endpoint"],
        access_key_id=lakefs_cfg["access_key_id"],
        secret_access_key=lakefs_cfg["secret_access_key"],
    )

    if args.show:
        rules = client.get_gc_rules(repository)
        print(json.dumps(rules, indent=2))
    elif args.delete:
        client.delete_gc_rules(repository)
        logger.info("Deleted GC rules for %s", repository)
    else:
        retention_cfg = config.get("retention", {})
        client.set_gc_rules(
            repository,
            default_retention_days=retention_cfg.get("default_retention_days", 14),
            branches=retention_cfg.get("branches", []),
        )
        logger.info("GC rules configured for %s", repository)


if __name__ == "__main__":
    main()
