"""Tests for the Spark GC runner command builder."""

from src.gc.spark_runner import SparkGCRunner, SparkSubmitConfig


def test_build_command_defaults():
    """Default config produces the expected docker run + spark-submit command."""
    config = SparkSubmitConfig(
        repository="my-repo",
        access_key_id="AKID",
        secret_access_key="SKEY",
        lakefs_endpoint="http://lakefs:8000/api/v1",
    )
    runner = SparkGCRunner(config)
    cmd = runner.build_command()

    assert cmd[0] == "docker"
    assert "run" in cmd
    assert "--rm" in cmd
    assert "spark-submit" in cmd
    assert "--class" in cmd
    assert "io.treeverse.gc.GarbageCollection" in cmd
    assert "my-repo" in cmd
    assert "us-east-1" in cmd

    # Check lakefs credentials are passed via --conf flags
    joined = " ".join(cmd)
    assert "spark.hadoop.lakefs.api.access_key=AKID" in joined
    assert "spark.hadoop.lakefs.api.secret_key=SKEY" in joined


def test_build_command_extra_conf():
    """Extra Spark conf entries appear in the command."""
    config = SparkSubmitConfig(
        repository="my-repo",
        access_key_id="AKID",
        secret_access_key="SKEY",
        extra_conf={"spark.executor.memory": "4g"},
    )
    runner = SparkGCRunner(config)
    cmd = runner.build_command()
    joined = " ".join(cmd)

    assert "spark.executor.memory=4g" in joined
