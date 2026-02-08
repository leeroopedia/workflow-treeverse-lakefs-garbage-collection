"""
Spark job runner for lakeFS garbage collection.

Builds and executes the ``docker run ... spark-submit`` command that
performs the actual deletion of unreferenced objects.
"""

import logging
import subprocess
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)


@dataclass
class SparkSubmitConfig:
    """Configuration for the Spark GC job.

    Attributes:
        image: Docker image containing the Spark GC job.
        master: Spark master URL (e.g. ``local[*]`` or ``spark://host:7077``).
        entry_point: Fully-qualified class name for the GC job.
        lakefs_endpoint: lakeFS API endpoint (as seen from inside the container).
        access_key_id: lakeFS access key.
        secret_access_key: lakeFS secret key.
        repository: Target repository name.
        region: Cloud storage region.
        run_id: GC prepare run ID (optional; some versions derive it internally).
        extra_conf: Additional Spark ``--conf`` key-value pairs.
    """

    image: str = "treeverse/lakefs-spark-gc:latest"
    master: str = "local[*]"
    entry_point: str = "io.treeverse.gc.GarbageCollection"
    lakefs_endpoint: str = "http://host.docker.internal:8000/api/v1"
    access_key_id: str = ""
    secret_access_key: str = ""
    repository: str = ""
    region: str = "us-east-1"
    run_id: str = ""
    extra_conf: dict[str, str] = field(default_factory=dict)


class SparkGCRunner:
    """Runs the lakeFS GC Spark job inside a Docker container."""

    def __init__(self, config: SparkSubmitConfig) -> None:
        self.config = config

    def build_command(self) -> list[str]:
        """Build the full ``docker run ... spark-submit ...`` command.

        Returns:
            List of command-line tokens.
        """
        cfg = self.config

        docker_args = [
            "docker", "run", "--rm",
            "--network", "host",
            "--add-host", "lakefs:127.0.0.1",
        ]

        spark_submit_args = [
            cfg.image,
            "spark-submit",
            "--master", cfg.master,
            "--class", cfg.entry_point,
            "--conf", f"spark.hadoop.lakefs.api.url={cfg.lakefs_endpoint}",
            "--conf", f"spark.hadoop.lakefs.api.access_key={cfg.access_key_id}",
            "--conf", f"spark.hadoop.lakefs.api.secret_key={cfg.secret_access_key}",
        ]

        for key, value in cfg.extra_conf.items():
            spark_submit_args.extend(["--conf", f"{key}={value}"])

        # The JAR is baked into the Docker image at a known path
        spark_submit_args.append("/app/gc.jar")

        # Program arguments: repository name and region
        program_args = [cfg.repository, cfg.region]

        return docker_args + spark_submit_args + program_args

    def run(self) -> int:
        """Execute the Spark GC job.

        Returns:
            Process exit code (0 = success).

        Raises:
            FileNotFoundError: If ``docker`` is not found on PATH.
        """
        cmd = self.build_command()
        logger.info("Running Spark GC job: %s", " ".join(cmd))

        process = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
        )

        if process.stdout:
            for line in process.stdout.strip().splitlines():
                logger.info("[spark-gc stdout] %s", line)
        if process.stderr:
            for line in process.stderr.strip().splitlines():
                logger.warning("[spark-gc stderr] %s", line)

        if process.returncode == 0:
            logger.info("Spark GC job completed successfully")
        else:
            logger.error(
                "Spark GC job failed with exit code %d", process.returncode
            )

        return process.returncode
