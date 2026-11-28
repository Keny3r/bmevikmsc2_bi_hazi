from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"

DATABASE_URL = "postgresql+psycopg2://hopopt:hopopt_password@localhost:5432/hopopt_dwh"

# Unit & currency conversion constants (USDA / YVH -> Metric / EUR)
LB_TO_KG = 0.45359237
ACRE_TO_HA = 0.40468564
USD_TO_EUR = 0.92

URLS = {
    "punkapi_zip": "https://github.com/sammdec/punkapi/archive/refs/heads/master.zip",
    "hops_json": "https://raw.githubusercontent.com/kasperg3/HopDatabase/main/website/public/data/hops.json",
    "yvh_products_api": "https://yakimavalleyhops.com/products.json",
    "usda_zips": {
        "2023": "https://esmis.nal.usda.gov/sites/default/release-files/s7526c41m/4b29ct10c/z603sk54k/hopsan23.zip",
        "2024": "https://esmis.nal.usda.gov/sites/default/release-files/s7526c41m/cj82n3552/v979wz56k/hopsan24.zip",
        "2025": "https://esmis.nal.usda.gov/sites/default/release-files/795696/hopsan25.zip",
    },
}
