import io
import json
import shutil
import sys
import zipfile
from pathlib import Path

import requests
from prefect import flow, task

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import BRONZE_DIR, URLS


@task(name="Ingest PunkAPI Recipes", retries=2, retry_delay_seconds=5)
def ingest_punkapi() -> None:
    """Download PunkAPI zip in memory and extract recipe JSONs to data/bronze/punkapi/."""
    target_dir = BRONZE_DIR / "punkapi"
    shutil.rmtree(target_dir, ignore_errors=True)
    target_dir.mkdir(parents=True, exist_ok=True)

    resp = requests.get(URLS["punkapi_zip"], timeout=30)
    resp.raise_for_status()

    with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
        for member in zf.namelist():
            if "/data/" in member and member.endswith(".json"):
                (target_dir / Path(member).name).write_bytes(zf.read(member))


@task(name="Ingest HopDatabase Profiles", retries=2, retry_delay_seconds=5)
def ingest_hop_database() -> None:
    """Download unified HopDatabase JSON to data/bronze/hop_database/hops.json."""
    target_dir = BRONZE_DIR / "hop_database"
    shutil.rmtree(target_dir, ignore_errors=True)
    target_dir.mkdir(parents=True, exist_ok=True)

    resp = requests.get(URLS["hops_json"], timeout=30)
    resp.raise_for_status()
    (target_dir / "hops.json").write_bytes(resp.content)


@task(name="Ingest USDA Hop Reports", retries=2, retry_delay_seconds=5)
def ingest_usda_reports() -> None:
    """Download and extract USDA National Hop Report CSVs (2023-2025) to data/bronze/usda/{year}/."""
    base_dir = BRONZE_DIR / "usda"
    shutil.rmtree(base_dir, ignore_errors=True)

    for year, url in URLS["usda_zips"].items():
        year_dir = base_dir / year
        year_dir.mkdir(parents=True, exist_ok=True)

        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
            zf.extractall(year_dir)


@task(name="Ingest Yakima Valley Hops Prices", retries=2, retry_delay_seconds=5)
def ingest_yakima_valley_hops() -> None:
    """Download Yakima Valley Hops spot price catalog to data/bronze/yakima_valley_hops/products.json."""
    target_dir = BRONZE_DIR / "yakima_valley_hops"
    shutil.rmtree(target_dir, ignore_errors=True)
    target_dir.mkdir(parents=True, exist_ok=True)

    products = []
    for page in range(1, 10):
        resp = requests.get(f"{URLS['yvh_products_api']}?limit=250&page={page}", timeout=30)
        resp.raise_for_status()
        batch = resp.json().get("products", [])
        if not batch:
            break
        products.extend(batch)

    (target_dir / "products.json").write_text(
        json.dumps(products, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )


@flow(name="Bronze Layer Ingestion Flow", log_prints=True)
def run_bronze_ingestion() -> None:
    ingest_punkapi()
    ingest_hop_database()
    ingest_usda_reports()
    ingest_yakima_valley_hops()


if __name__ == "__main__":
    run_bronze_ingestion()
