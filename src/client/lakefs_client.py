"""
HTTP client for the lakeFS REST API.

Wraps the GC-related endpoints: retention rules, prepare commits,
object listing, and presigned-URL verification.
"""

import logging
from typing import Any, Optional

import requests

logger = logging.getLogger(__name__)


class LakeFSClient:
    """Thin wrapper around the lakeFS REST API for GC operations."""

    def __init__(
        self,
        endpoint: str,
        access_key_id: str,
        secret_access_key: str,
        timeout: int = 30,
    ) -> None:
        self.endpoint = endpoint.rstrip("/")
        self.session = requests.Session()
        self.session.auth = (access_key_id, secret_access_key)
        self.session.headers.update({"Content-Type": "application/json"})
        self.timeout = timeout

    # ------------------------------------------------------------------
    # Retention rules
    # ------------------------------------------------------------------

    def get_gc_rules(self, repository: str) -> dict[str, Any]:
        """Retrieve current GC retention rules for a repository.

        Args:
            repository: The lakeFS repository name.

        Returns:
            Dict with ``default_retention_days`` and ``branches`` list.
        """
        url = f"{self.endpoint}/repositories/{repository}/settings/gc_rules"
        resp = self.session.get(url, timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    def set_gc_rules(
        self,
        repository: str,
        default_retention_days: int,
        branches: list[dict[str, Any]],
    ) -> None:
        """Set GC retention rules for a repository.

        Args:
            repository: The lakeFS repository name.
            default_retention_days: Default retention period in days.
            branches: List of per-branch rules, each with
                ``branch_id`` (str) and ``retention_days`` (int).
        """
        url = f"{self.endpoint}/repositories/{repository}/settings/gc_rules"
        body = {
            "default_retention_days": default_retention_days,
            "branches": branches,
        }
        resp = self.session.put(url, json=body, timeout=self.timeout)
        resp.raise_for_status()
        logger.info(
            "Set GC rules for %s: default=%d days, %d branch rules",
            repository,
            default_retention_days,
            len(branches),
        )

    def delete_gc_rules(self, repository: str) -> None:
        """Delete GC retention rules for a repository.

        Args:
            repository: The lakeFS repository name.
        """
        url = f"{self.endpoint}/repositories/{repository}/settings/gc_rules"
        resp = self.session.delete(url, timeout=self.timeout)
        resp.raise_for_status()
        logger.info("Deleted GC rules for %s", repository)

    # ------------------------------------------------------------------
    # GC prepare
    # ------------------------------------------------------------------

    def prepare_gc_commits(self, repository: str) -> dict[str, Any]:
        """Prepare garbage collection commit metadata.

        Triggers the server-side analysis that identifies which commits
        are reachable and produces metadata consumed by the Spark GC job.

        Args:
            repository: The lakeFS repository name.

        Returns:
            Dict with ``run_id``, ``gc_commits_location``,
            ``gc_addresses_location``, and optionally
            ``gc_commits_presigned_url``.
        """
        url = f"{self.endpoint}/repositories/{repository}/gc/prepare_commits"
        resp = self.session.post(url, timeout=self.timeout)
        resp.raise_for_status()
        data = resp.json()
        logger.info(
            "GC prepare complete for %s: run_id=%s",
            repository,
            data.get("run_id"),
        )
        return data

    # ------------------------------------------------------------------
    # Object listing / verification
    # ------------------------------------------------------------------

    def list_objects(
        self,
        repository: str,
        ref: str,
        prefix: str = "",
        presign: bool = False,
        amount: int = 100,
        after: str = "",
    ) -> dict[str, Any]:
        """List objects under a ref in the repository.

        Args:
            repository: The lakeFS repository name.
            ref: Branch, tag, or commit ID.
            prefix: Filter results to this path prefix.
            presign: If True, include presigned physical URLs.
            amount: Page size.
            after: Pagination cursor.

        Returns:
            Dict with ``pagination`` and ``results`` list.
        """
        url = f"{self.endpoint}/repositories/{repository}/refs/{ref}/objects/ls"
        params: dict[str, Any] = {"amount": amount, "presign": presign}
        if prefix:
            params["prefix"] = prefix
        if after:
            params["after"] = after
        resp = self.session.get(url, params=params, timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    @staticmethod
    def check_physical_url(url: str) -> bool:
        """Check whether a presigned physical URL is still accessible.

        Args:
            url: Presigned URL to check.

        Returns:
            True if the object exists (HTTP 2xx), False if 404.

        Raises:
            requests.HTTPError: For unexpected status codes.
        """
        resp = requests.get(url, timeout=30)
        if 200 <= resp.status_code <= 299:
            return True
        if resp.status_code == 404:
            return False
        resp.raise_for_status()
        return False  # unreachable, satisfies type checker

    # ------------------------------------------------------------------
    # Health check
    # ------------------------------------------------------------------

    def health_check(self) -> bool:
        """Check whether the lakeFS server is reachable.

        Returns:
            True if the server responds to a health check.
        """
        try:
            url = f"{self.endpoint}/healthcheck"
            resp = self.session.get(url, timeout=self.timeout)
            return resp.status_code == 204
        except requests.ConnectionError:
            return False
