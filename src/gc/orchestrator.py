"""
End-to-end garbage collection orchestrator.

Coordinates the full GC lifecycle:
  1. Configure retention rules
  2. Prepare GC metadata
  3. Run the Spark GC job
  4. Verify results
"""

import logging
from dataclasses import dataclass
from typing import Any, Optional

from src.client.lakefs_client import LakeFSClient
from src.gc.spark_runner import SparkGCRunner, SparkSubmitConfig

logger = logging.getLogger(__name__)


@dataclass
class GCResult:
    """Outcome of a garbage collection run.

    Attributes:
        run_id: Identifier assigned by the prepare step.
        spark_exit_code: Exit code from the Spark GC job.
        verified: Whether post-GC verification was performed.
        objects_checked: Number of objects checked during verification.
        objects_missing: Number of objects confirmed deleted.
    """

    run_id: str
    spark_exit_code: int
    verified: bool = False
    objects_checked: int = 0
    objects_missing: int = 0


class GCOrchestrator:
    """Orchestrates the full lakeFS garbage collection workflow."""

    def __init__(
        self,
        client: LakeFSClient,
        repository: str,
        spark_config: SparkSubmitConfig,
    ) -> None:
        self.client = client
        self.repository = repository
        self.spark_config = spark_config

    # ------------------------------------------------------------------
    # Step 1: Configure retention rules
    # ------------------------------------------------------------------

    def configure_retention(
        self,
        default_retention_days: int,
        branches: list[dict[str, Any]],
    ) -> None:
        """Set GC retention rules on the repository.

        Args:
            default_retention_days: Fallback retention period.
            branches: Per-branch overrides, each with
                ``branch_id`` and ``retention_days``.
        """
        logger.info(
            "Step 1/4: Configuring retention rules (default=%d days, %d branch rules)",
            default_retention_days,
            len(branches),
        )
        self.client.set_gc_rules(
            self.repository, default_retention_days, branches
        )

    # ------------------------------------------------------------------
    # Step 2: Prepare GC metadata
    # ------------------------------------------------------------------

    def prepare(self) -> dict[str, Any]:
        """Trigger the GC prepare phase.

        Returns:
            Prepare response containing ``run_id`` and metadata locations.
        """
        logger.info("Step 2/4: Preparing GC metadata")
        return self.client.prepare_gc_commits(self.repository)

    # ------------------------------------------------------------------
    # Step 3: Execute the Spark GC job
    # ------------------------------------------------------------------

    def execute_gc_job(self) -> int:
        """Run the Spark-based garbage collection job.

        Returns:
            Spark job exit code (0 = success).
        """
        logger.info("Step 3/4: Executing Spark GC job")
        self.spark_config.repository = self.repository
        runner = SparkGCRunner(self.spark_config)
        return runner.run()

    # ------------------------------------------------------------------
    # Step 4: Verify results
    # ------------------------------------------------------------------

    def verify(
        self,
        ref: str = "main",
        expected_existing: Optional[dict[str, bool]] = None,
        presigned_urls: Optional[dict[str, str]] = None,
    ) -> dict[str, Any]:
        """Verify GC results by listing objects and checking presigned URLs.

        Args:
            ref: Branch or commit to list objects from.
            expected_existing: Optional map of ``{filename: should_exist}``.
                When provided together with ``presigned_urls``, each URL
                is checked to confirm physical deletion.
            presigned_urls: Map of ``{filename: presigned_url}`` obtained
                before GC ran.

        Returns:
            Dict with ``object_count`` and, when expectations are provided,
            ``checked``, ``missing``, and ``mismatches``.
        """
        logger.info("Step 4/4: Verifying GC results")

        # List remaining objects
        listing = self.client.list_objects(
            self.repository, ref, presign=False, amount=1000
        )
        object_count = len(listing.get("results", []))
        logger.info("Objects remaining on ref '%s': %d", ref, object_count)

        result: dict[str, Any] = {"object_count": object_count}

        # Physical deletion verification
        if expected_existing and presigned_urls:
            checked = 0
            missing = 0
            mismatches: list[str] = []

            for filename, should_exist in expected_existing.items():
                url = presigned_urls.get(filename)
                if not url:
                    continue
                exists = self.client.check_physical_url(url)
                checked += 1
                if not exists:
                    missing += 1
                if exists != should_exist:
                    status = "exists" if exists else "deleted"
                    expected = "exist" if should_exist else "be deleted"
                    mismatches.append(
                        f"{filename}: {status} (expected to {expected})"
                    )
                    logger.warning("Verification mismatch: %s", mismatches[-1])

            result.update(
                {"checked": checked, "missing": missing, "mismatches": mismatches}
            )

            if mismatches:
                logger.warning(
                    "Verification found %d mismatches out of %d checks",
                    len(mismatches),
                    checked,
                )
            else:
                logger.info("All %d checks passed", checked)

        return result

    # ------------------------------------------------------------------
    # Full run
    # ------------------------------------------------------------------

    def run(
        self,
        default_retention_days: int,
        branches: list[dict[str, Any]],
        verify_ref: str = "main",
        skip_retention_config: bool = False,
    ) -> GCResult:
        """Execute the full garbage collection workflow.

        Args:
            default_retention_days: Fallback retention period.
            branches: Per-branch retention overrides.
            verify_ref: Branch to verify after GC.
            skip_retention_config: If True, skip step 1 (use existing rules).

        Returns:
            A ``GCResult`` summarizing the run.
        """
        # Step 1
        if not skip_retention_config:
            self.configure_retention(default_retention_days, branches)

        # Step 2
        prepare_resp = self.prepare()
        run_id = prepare_resp["run_id"]

        # Step 3
        exit_code = self.execute_gc_job()
        if exit_code != 0:
            logger.error("GC job failed — skipping verification")
            return GCResult(run_id=run_id, spark_exit_code=exit_code)

        # Step 4
        verification = self.verify(ref=verify_ref)

        return GCResult(
            run_id=run_id,
            spark_exit_code=exit_code,
            verified=True,
            objects_checked=verification.get("checked", 0),
            objects_missing=verification.get("missing", 0),
        )
