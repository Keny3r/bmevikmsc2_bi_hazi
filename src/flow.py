import sys
from pathlib import Path

import pytest
from prefect import flow, task

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.pipelines.bronze_ingestion import run_bronze_ingestion
from src.pipelines.gold_loading import run_gold_loading
from src.pipelines.silver_transformation import run_silver_transformation


@task(name="Run Silver Data Quality Tests")
def run_silver_tests() -> None:
    exit_code = pytest.main(["-v", str(PROJECT_ROOT / "tests" / "test_silver.py")])
    if exit_code != 0:
        raise RuntimeError(f"Silver data quality tests failed with exit code {exit_code}")


@task(name="Run Gold Data Quality Tests")
def run_gold_tests() -> None:
    exit_code = pytest.main(["-v", str(PROJECT_ROOT / "tests" / "test_gold.py")])
    if exit_code != 0:
        raise RuntimeError(f"Gold data quality tests failed with exit code {exit_code}")


@flow(name="HopOpt Master ETL Pipeline", log_prints=True)
def run_master_pipeline() -> None:
    run_bronze_ingestion()
    run_silver_transformation()
    run_silver_tests()
    run_gold_loading()
    run_gold_tests()


if __name__ == "__main__":
    run_master_pipeline()
