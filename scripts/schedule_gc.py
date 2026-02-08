#!/usr/bin/env python3
"""
Run the GC workflow on a cron schedule.

For production deployments, prefer an external scheduler
(Airflow, Kubernetes CronJob, etc.) over this built-in loop.

Usage:
    python scripts/schedule_gc.py --config config/default.yaml
    python scripts/schedule_gc.py --config config/default.yaml --cron "0 3 * * 0"

Environment variables (override config file):
    LAKEFS_ENDPOINT           lakeFS API endpoint
    LAKEFS_ACCESS_KEY_ID      lakeFS access key
    LAKEFS_SECRET_ACCESS_KEY  lakeFS secret key
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.client.lakefs_client import LakeFSClient
from src.gc.orchestrator import GCOrchestrator
from src.gc.spark_runner import SparkSubmitConfig
from src.scheduler.cron_scheduler import CronScheduler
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
    parser.add_argument(
        "--cron",
        type=str,
        default=None,
        help='Override cron expression (default from config, e.g. "0 2 * * 0")',
    )
    args = parser.parse_args()

    config = load_config(args.config)
    lakefs_cfg = config["lakefs"]
    repository = args.repository or config.get("repository", "")

    schedule_cfg = config.get("schedule", {})
    cron_expr = args.cron or schedule_cfg.get("cron", "0 2 * * 0")

    client = LakeFSClient(
        endpoint=lakefs_cfg["endpoint"],
        access_key_id=lakefs_cfg["access_key_id"],
        secret_access_key=lakefs_cfg["secret_access_key"],
    )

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

    orchestrator = GCOrchestrator(client, repository, spark_submit)
    retention_cfg = config.get("retention", {})

    def run_gc() -> None:
        orchestrator.run(
            default_retention_days=retention_cfg.get("default_retention_days", 14),
            branches=retention_cfg.get("branches", []),
            verify_ref=config.get("verify", {}).get("ref", "main"),
        )

    logger.info("Starting scheduled GC for %s with cron: %s", repository, cron_expr)
    scheduler = CronScheduler(cron_expr, run_gc)
    scheduler.start()


if __name__ == "__main__":
    main()
