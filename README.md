# lakeFS Garbage Collection Workflow

> Reclaim storage space in lakeFS by removing unreferenced data objects based on configurable retention policies.

## Overview

### What is this?

When you work with lakeFS — branching, overwriting files, deleting branches — the underlying object storage accumulates objects that are no longer referenced by any live commit or branch. This workflow automates the process of finding and deleting those orphaned objects so you stop paying for storage you no longer need.

### Why use this?

Without garbage collection, storage costs grow indefinitely even after data is deleted from lakeFS. Manually tracking which physical objects are still referenced across all branches, commits, and tags is impractical. This workflow handles the full lifecycle: setting retention policies, identifying unreferenced objects, safely deleting them via a Spark job, and verifying the results.

### When to use this?

- Storage costs are growing faster than your actual data footprint
- You've deleted branches or overwritten large amounts of data
- Compliance requirements mandate physical deletion of expired data
- You want automated, periodic storage maintenance for your data lake

**Example use cases:**

- Weekly storage optimization for an active data lake with many feature branches
- Post-cleanup after removing experimental branches from a shared repository
- Enforcing data retention policies for regulatory compliance (e.g. GDPR right-to-erasure)

---

## Quick Start

### Prerequisites

- Python 3.10+
- A running [lakeFS](https://lakefs.io) instance (v0.100+)
- Docker (for the Spark-based GC job)
- lakeFS access credentials (access key ID and secret key)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-treeverse-lakefs-garbage-collection.git
cd workflow-treeverse-lakefs-garbage-collection
pip install -r requirements.txt
```

### Basic Usage

```bash
# Set your lakeFS credentials
export LAKEFS_ENDPOINT="http://localhost:8000/api/v1"
export LAKEFS_ACCESS_KEY_ID="your-access-key"
export LAKEFS_SECRET_ACCESS_KEY="your-secret-key"

# Run the full GC workflow
python scripts/run_gc.py --config config/default.yaml --repository my-repo
```

---

## Project Structure

```
workflow-treeverse-lakefs-garbage-collection/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── default.yaml              # Default GC configuration
├── src/
│   ├── __init__.py
│   ├── client/
│   │   ├── __init__.py
│   │   └── lakefs_client.py      # lakeFS REST API client
│   ├── gc/
│   │   ├── __init__.py
│   │   ├── orchestrator.py       # End-to-end GC workflow orchestrator
│   │   └── spark_runner.py       # Spark job Docker execution
│   ├── scheduler/
│   │   ├── __init__.py
│   │   └── cron_scheduler.py     # Built-in cron-like scheduler
│   └── utils/
│       ├── __init__.py
│       └── config.py             # YAML config loader with env-var overrides
├── scripts/
│   ├── run_gc.py                 # Main entry point: full GC workflow
│   ├── configure_rules.py        # Manage retention rules standalone
│   └── schedule_gc.py            # Run GC on a cron schedule
└── tests/
    ├── __init__.py
    ├── test_config.py
    ├── test_spark_runner.py
    └── test_cron_scheduler.py
```

**Why this structure?** Garbage collection is a multi-step data engineering pipeline that combines API interaction, external job execution (Spark), and optional scheduling. The code is organized by responsibility: `client/` isolates HTTP communication, `gc/` contains the core orchestration and Spark logic, `scheduler/` handles periodic execution, and `utils/` provides shared configuration loading.

---

## Configuration

All settings live in a single YAML file (default: `config/default.yaml`). Sensitive values can be overridden with environment variables.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `lakefs.endpoint` | lakeFS API base URL | `http://localhost:8000/api/v1` |
| `lakefs.access_key_id` | lakeFS access key (or `LAKEFS_ACCESS_KEY_ID` env var) | — |
| `lakefs.secret_access_key` | lakeFS secret key (or `LAKEFS_SECRET_ACCESS_KEY` env var) | — |
| `repository` | Target lakeFS repository name | `my-repo` |
| `retention.default_retention_days` | Default retention period for all branches | `14` |
| `retention.branches` | Per-branch retention overrides (list of `{branch_id, retention_days}`) | main=30, develop=14 |
| `spark.image` | Docker image for the Spark GC job | `treeverse/lakefs-spark-gc:latest` |
| `spark.region` | Cloud storage region | `us-east-1` |
| `schedule.cron` | Cron expression for periodic runs | `0 2 * * 0` (Sundays 02:00 UTC) |

### Environment Variable Overrides

```bash
export LAKEFS_ENDPOINT="http://lakefs.prod.internal:8000/api/v1"
export LAKEFS_ACCESS_KEY_ID="AKIAIOSFODNN7EXAMPLE"
export LAKEFS_SECRET_ACCESS_KEY="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
```

---

## Detailed Usage

### Step-by-Step Guide

The GC workflow proceeds through four steps:

**Step 1 — Configure Retention Rules**

Set how long unreferenced data is kept per branch. The `main` branch typically gets a longer retention window to allow rollbacks; short-lived feature branches can use a shorter period.

```bash
# Set rules from config
python scripts/configure_rules.py --config config/default.yaml

# View current rules
python scripts/configure_rules.py --config config/default.yaml --show

# Delete rules
python scripts/configure_rules.py --config config/default.yaml --delete
```

**Step 2 — Prepare GC Metadata**

The lakeFS server scans all branches, commits, and tags to identify which objects are still referenced. This step is read-only.

**Step 3 — Execute the Spark GC Job**

A Spark application (running in Docker) reads the prepared metadata, applies retention rules, and deletes unreferenced objects from the underlying storage. The job needs write access to the storage bucket.

**Step 4 — Verify Results**

List objects on the target branch to confirm that referenced data is intact and unreferenced data has been removed.

All four steps run automatically with `run_gc.py`:

```bash
# Full workflow
python scripts/run_gc.py --config config/default.yaml

# Skip retention config (use existing rules)
python scripts/run_gc.py --config config/default.yaml --skip-retention

# Preview the Spark command without running it
python scripts/run_gc.py --config config/default.yaml --dry-run

# Run steps 1, 2, 4 only (skip Spark job — useful for testing API integration)
python scripts/run_gc.py --config config/default.yaml --skip-spark
```

### Scheduling Periodic GC

For a simple setup, use the built-in scheduler:

```bash
# Run GC every Sunday at 02:00 UTC
python scripts/schedule_gc.py --config config/default.yaml

# Custom schedule
python scripts/schedule_gc.py --config config/default.yaml --cron "0 3 * * 0"
```

For production deployments, use an external scheduler:

```bash
# Kubernetes CronJob, Airflow DAG, or system cron
0 2 * * 0  cd /path/to/repo && python scripts/run_gc.py --config config/default.yaml
```

---

## Development

### Running Tests

```bash
pip install pytest
pytest tests/
```

### Code Style

The project uses standard Python conventions: type hints on all function signatures, docstrings on public APIs, and logging instead of print statements.

---

## References

- [lakeFS Documentation](https://docs.lakefs.io)
- [lakeFS Garbage Collection Guide](https://docs.lakefs.io/howto/garbage-collection.html)
- [lakeFS GitHub Repository](https://github.com/treeverse/lakeFS)
- [lakeFS API Reference](https://docs.lakefs.io/reference/api.html)

---

## License

This project is provided under the [MIT License](https://opensource.org/licenses/MIT).
