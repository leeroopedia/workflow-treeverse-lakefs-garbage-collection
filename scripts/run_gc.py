#!/usr/bin/env python3
"""
Run the lakeFS garbage collection workflow.

Executes all four GC steps end-to-end: configure retention rules,
prepare GC metadata, run the Spark GC job, and verify results.

Usage:
    python scripts/run_gc.py --config config/default.yaml
    python scripts/run_gc.py --config config/default.yaml --skip-retention
    python scripts/run_gc.py --help

Environment variables (override config file):
    LAKEFS_ENDPOINT           lakeFS API endpoint
    LAKEFS_ACCESS_KEY_ID      lakeFS access key
    LAKEFS_SECRET_ACCESS_KEY  lakeFS secret key
"""

import argparse
import logging
import sys
from pathlib import Path

# Allow running from the repo root: ``python scripts/run_gc.py``
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.client.lakefs_client import LakeFSClient
from src.gc.orchestrator import GCOrchestrator
from src.gc.spark_runner import SparkSubmitConfig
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
        help="Path to YAML configuration file (default: config/default.yaml)",
    )
    parser.add_argument(
        "--repository",
        type=str,
        default=None,
        help="Override the target repository name from the config file",
    )
    parser.add_argument(
        "--skip-retention",
        action="store_true",
        help="Skip step 1 (retention rule configuration) and use existing rules",
    )
    parser.add_argument(
        "--skip-spark",
        action="store_true",
        help="Skip step 3 (Spark GC job) — useful for testing steps 1-2 and 4",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the Spark command that would be run without executing it",
    )
    args = parser.parse_args()

    # Load configuration
    config = load_config(args.config)
    lakefs_cfg = config["lakefs"]
    repository = args.repository or config.get("repository", "")
    if not repository:
        logger.error("No repository specified (use --repository or set in config)")
        sys.exit(1)

    # Build client
    client = LakeFSClient(
        endpoint=lakefs_cfg["endpoint"],
        access_key_id=lakefs_cfg["access_key_id"],
        secret_access_key=lakefs_cfg["secret_access_key"],
    )

    # Health check
    if not client.health_check():
        logger.error("Cannot reach lakeFS at %s", lakefs_cfg["endpoint"])
        sys.exit(1)
    logger.info("Connected to lakeFS at %s", lakefs_cfg["endpoint"])

    # Build Spark config
    spark_cfg = config.get("spark", {})
    spark_submit = SparkSubmitConfig(
        image=spark_cfg.get("image", "treeverse/lakefs-spark-gc:latest"),
        master=spark_cfg.get("master", "local[*]"),
        entry_point=spark_cfg.get("entry_point", "io.treeverse.gc.GarbageCollection"),
        lakefs_endpoint=lakefs_cfg["endpoint"],
        access_key_id=lakefs_cfg["access_key_id"],
        secret_access_key=lakefs_cfg["secret_access_key"],
        repository=repository,
        region=spark_cfg.get("region", "us-east-1"),
        extra_conf=spark_cfg.get("extra_conf", {}),
    )

    # Orchestrate
    orchestrator = GCOrchestrator(client, repository, spark_submit)

    retention_cfg = config.get("retention", {})
    default_days = retention_cfg.get("default_retention_days", 14)
    branches = retention_cfg.get("branches", [])

    if args.dry_run:
        from src.gc.spark_runner import SparkGCRunner
        runner = SparkGCRunner(spark_submit)
        cmd = runner.build_command()
        logger.info("Dry run — Spark command:\n  %s", " ".join(cmd))
        sys.exit(0)

    if args.skip_spark:
        # Run steps 1, 2, and 4 only
        if not args.skip_retention:
            orchestrator.configure_retention(default_days, branches)
        prepare_resp = orchestrator.prepare()
        logger.info("GC prepare run_id: %s", prepare_resp["run_id"])
        verify_cfg = config.get("verify", {})
        if verify_cfg.get("enabled", True):
            orchestrator.verify(ref=verify_cfg.get("ref", "main"))
        logger.info("Done (Spark job skipped)")
        sys.exit(0)

    result = orchestrator.run(
        default_retention_days=default_days,
        branches=branches,
        verify_ref=config.get("verify", {}).get("ref", "main"),
        skip_retention_config=args.skip_retention,
    )

    logger.info("GC run complete: run_id=%s, exit_code=%d", result.run_id, result.spark_exit_code)
    if result.spark_exit_code != 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
