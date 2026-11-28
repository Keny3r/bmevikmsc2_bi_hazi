import csv
import json
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from prefect import flow, task
from sqlalchemy import create_engine, text

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import ACRE_TO_HA, BRONZE_DIR, DATABASE_URL, LB_TO_KG, USD_TO_EUR

HOP_ALIASES = {
    "fuggles": "fuggle",
    "goldings": "golding",
    "golding (uk)": "golding",
    "us goldings": "golding",
    "east kent goldings": "east kent golding",
    "east kent golding [ekg]": "east kent golding",
    "saphire": "saphir",
    "tomahawk": "columbus",
    "columbus / tomahawk": "columbus",
    "columbus/tomahawk/zeus": "columbus",
    "columbus/tomahawk /zeus": "columbus",
    "columbus/tomahawk/zeus (ctz)": "columbus",
    "columbus/tomahawk /zeus (ctz)": "columbus",
    "ctz": "columbus",
    "zeus": "columbus",
    "columbus extract": "columbus",
    "c02 extract": "columbus",
    "co2 extract": "columbus",
    "hop extract": "columbus",
    "equinox": "ekuanot",
    "hbc 366": "ekuanot",
    "exp 366": "ekuanot",
    "hbc 369": "mosaic",
    "hallertauer blanc": "hallertau blanc",
    "hercules": "herkules",
    "mt.hood": "mt. hood",
    "mount hood": "mt. hood",
    "pacific hallertau": "pacifica",
    "dana": "extra styrian dana",
    "tettnang": "tettnanger",
    "us tettnang": "tettnanger",
    "tettnang tettnanger": "tettnanger",
    "styrian goldings": "styrian golding",
    "styrian golding (celeia)": "styrian golding",
    "nz nelson sauvin": "nelson sauvin",
    "german cascade": "cascade",
    "german comet": "comet",
    "us saaz": "saaz",
    "czech saaz": "saaz",
    "german saaz": "saaz",
    "saazer": "saaz",
    "us mittelfrüh": "hallertauer mittelfrüh",
    "hallertauer mittelfruher": "hallertauer mittelfrüh",
    "hallertauer mittelfrueh": "hallertauer mittelfrüh",
    "hallertau mittelfrüh": "hallertauer mittelfrüh",
    "hallertauer magnum": "magnum",
    "us magnum": "magnum",
    "german magnum": "magnum",
    "elami": "elani",
    "bramling cross/ first gold": "bramling cross",
}

SUPPLEMENTAL_HOPS = [
    {
        "hop_key": "pioneer", "hop_name": "Pioneer", "country": "UK", "brewing_purpose": "Dual-Purpose",
        "avg_alpha": 9.0, "avg_beta": 3.75, "avg_oil": 1.3, "avg_cohumulone": 36.0,
        "aroma_citrus": 3, "aroma_resin_pine": 1, "aroma_spice": 2, "aroma_herbal": 3,
        "aroma_grassy": 1, "aroma_floral": 2, "aroma_berry": 0, "aroma_stone_fruit": 0, "aroma_tropical_fruit": 0,
    },
    {
        "hop_key": "jester", "hop_name": "Jester", "country": "UK", "brewing_purpose": "Dual-Purpose",
        "avg_alpha": 8.0, "avg_beta": 4.5, "avg_oil": 1.15, "avg_cohumulone": 26.0,
        "aroma_citrus": 3, "aroma_resin_pine": 1, "aroma_spice": 1, "aroma_herbal": 2,
        "aroma_grassy": 1, "aroma_floral": 1, "aroma_berry": 2, "aroma_stone_fruit": 1, "aroma_tropical_fruit": 3,
    },
    {
        "hop_key": "green bullet", "hop_name": "Green Bullet", "country": "New Zealand", "brewing_purpose": "Bittering",
        "avg_alpha": 12.5, "avg_beta": 6.75, "avg_oil": 1.2, "avg_cohumulone": 38.5,
        "aroma_citrus": 1, "aroma_resin_pine": 3, "aroma_spice": 2, "aroma_herbal": 1,
        "aroma_grassy": 0, "aroma_floral": 2, "aroma_berry": 1, "aroma_stone_fruit": 1, "aroma_tropical_fruit": 1,
    },
]


def canonical_hop_name(raw_name: str) -> str:
    """Normalize hop variety names across PunkAPI, HopDatabase, USDA, and Yakima Valley Hops."""
    if not raw_name:
        return ""
    s = raw_name.strip()
    s = re.sub(r"\s+(Hops|Hop Pellets|Pellet Hops|Pellets)\b.*$", "", s, flags=re.IGNORECASE)
    s = re.sub(r"\s+(R|TM)\b", "", s)
    s = re.sub(r"[®™!]", "", s)
    s = s.split(",")[0].strip()
    s = re.sub(r"\s+", " ", s).strip().lower()
    m = re.match(r"^([a-z0-9\.\-\s]+?)\s+(hbc|yqh|hs|or|ycr|adha)[\s\-]?\d+.*$", s)
    if m and m.group(1).strip() not in ("hbc", "exp"):
        s = m.group(1).strip()
    return HOP_ALIASES.get(s, s)


def infer_style(name: str, tagline: str) -> str:
    """Classify beer style from recipe name and tagline."""
    text_val = f"{name} {tagline}".lower()
    for token, style in [
        ("imperial stout", "Imperial Stout"), ("stout", "Stout"), ("porter", "Porter"),
        ("double ipa", "Double / Imperial IPA"), ("imperial ipa", "Double / Imperial IPA"),
        ("ipa", "IPA"), ("pale ale", "Pale Ale"), ("saison", "Saison / Farmhouse"),
        ("lager", "Lager / Pilsner"), ("pils", "Lager / Pilsner"),
        ("wheat", "Wheat Beer"), ("weizen", "Wheat Beer"),
        ("sour", "Sour / Wild Ale"), ("gose", "Sour / Wild Ale"), ("berliner", "Sour / Wild Ale"),
        ("barley wine", "Barley Wine"), ("scotch ale", "Belgian / Strong Ale"),
        ("tripel", "Belgian / Strong Ale"), ("quad", "Belgian / Strong Ale"),
    ]:
        if token in text_val:
            return style
    return "Specialty / Craft Ale"


@task(name="Build Silver Hops Table")
def build_silver_hops() -> pd.DataFrame:
    """Clean hop chemical and aroma profiles into a lean silver.hops table."""
    raw_hops = json.loads((BRONZE_DIR / "hop_database" / "hops.json").read_text(encoding="utf-8"))
    rows = list(SUPPLEMENTAL_HOPS)

    for h in raw_hops:
        canon = canonical_hop_name(h.get("name", ""))
        if not canon:
            continue
        stats = h.get("brewing_stats") or {}
        aromas = h.get("aromas") or {}

        rows.append({
            "hop_key": canon,
            "hop_name": h.get("name", "").strip(),
            "country": h.get("country") or "Unknown",
            "brewing_purpose": stats.get("brewing_purpose") or "Dual-Purpose",
            "avg_alpha": float(stats.get("avg_alpha") or 0.0),
            "avg_beta": float(stats.get("avg_beta") or 0.0),
            "avg_oil": float(stats.get("avg_oil") or 0.0),
            "avg_cohumulone": float(stats.get("avg_cohumulone") or 0.0),
            "aroma_citrus": int(aromas.get("Citrus") or 0),
            "aroma_resin_pine": int(aromas.get("Resin/Pine") or 0),
            "aroma_spice": int(aromas.get("Spice") or 0),
            "aroma_herbal": int(aromas.get("Herbal") or 0),
            "aroma_grassy": int(aromas.get("Grassy") or 0),
            "aroma_floral": int(aromas.get("Floral") or 0),
            "aroma_berry": int(aromas.get("Berry") or 0),
            "aroma_stone_fruit": int(aromas.get("Stone Fruit") or 0),
            "aroma_tropical_fruit": int(aromas.get("Tropical Fruit") or 0),
        })

    df = pd.DataFrame(rows)
    df["_completeness"] = (df["avg_alpha"] > 0).astype(int) + (df["avg_beta"] > 0).astype(int) + (
        df[["aroma_citrus", "aroma_resin_pine", "aroma_tropical_fruit"]].sum(axis=1) > 0
    ).astype(int)
    df = df.sort_values(["hop_key", "_completeness"], ascending=[True, False]).drop_duplicates("hop_key").drop(columns=["_completeness"])

    for col in ["avg_alpha", "avg_beta", "avg_oil", "avg_cohumulone"]:
        median_val = round(float(df.loc[df[col] > 0, col].median()), 2)
        df[col] = df[col].replace(0.0, median_val).fillna(median_val)

    return df.reset_index(drop=True)


@task(name="Build Silver Hop Substitutions Table")
def build_silver_hop_substitutions(df_hops: pd.DataFrame, top_k: int = 5) -> pd.DataFrame:
    """Rank top-K hop substitutes per hop based on chemical and 9D aroma similarity."""
    chem_cols = ["avg_alpha", "avg_beta", "avg_oil", "avg_cohumulone"]
    aroma_cols = [
        "aroma_citrus", "aroma_resin_pine", "aroma_spice",
        "aroma_herbal", "aroma_grassy", "aroma_floral",
        "aroma_berry", "aroma_stone_fruit", "aroma_tropical_fruit",
    ]

    chem_mat = df_hops[chem_cols].to_numpy(dtype=float)
    chem_min = chem_mat.min(axis=0)
    chem_ptp = np.where((chem_mat.max(axis=0) - chem_min) == 0, 1.0, chem_mat.max(axis=0) - chem_min)
    chem_norm = (chem_mat - chem_min) / chem_ptp
    aroma_mat = df_hops[aroma_cols].to_numpy(dtype=float) / 5.0

    features = np.hstack([chem_norm * np.sqrt(0.5 / len(chem_cols)), aroma_mat * np.sqrt(0.5 / len(aroma_cols))])
    hop_keys = df_hops["hop_key"].tolist()
    alphas = df_hops["avg_alpha"].tolist()

    sub_rows = []
    for i in range(len(hop_keys)):
        dists = np.linalg.norm(features - features[i], axis=1)
        sims = 1.0 / (1.0 + dists * 2.5)
        rank = 0
        for j in np.argsort(-sims):
            if i == j:
                continue
            rank += 1
            if rank > top_k:
                break
            sub_rows.append({
                "source_hop_key": hop_keys[i],
                "substitute_hop_key": hop_keys[j],
                "rank": rank,
                "similarity_score": round(float(sims[j]), 4),
                "alpha_diff": round(abs(alphas[i] - alphas[j]), 2),
            })

    return pd.DataFrame(sub_rows)


@task(name="Build Silver Recipes & Hop Additions Tables")
def build_silver_recipes_and_hops(known_hop_keys: set[str]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Unpack PunkAPI JSONs into lean silver.recipes and silver.recipe_hops tables."""
    recipes = []
    recipe_hops = []

    for path in sorted((BRONZE_DIR / "punkapi").glob("*.json")):
        b = json.loads(path.read_text(encoding="utf-8"))
        recipe_id = int(b["id"])
        vol_liters = float((b.get("volume") or {}).get("value") or 20.0)
        name = (b.get("name") or "").strip()
        tagline = (b.get("tagline") or "").strip()

        valid_additions = []
        for h in b.get("ingredients", {}).get("hops", []):
            hop_key = canonical_hop_name(h.get("name") or "")
            amt = h.get("amount") or {}
            val = float(amt.get("value") or 0.0)
            unit = (amt.get("unit") or "grams").strip().lower()

            if hop_key not in known_hop_keys or unit not in ("grams", "kilogram", "kilograms", "kg"):
                continue
            amount_g = val * 1000.0 if unit in ("kilogram", "kilograms", "kg") else val
            if amount_g <= 0:
                continue

            raw_attr = (h.get("attribute") or "unknown").strip().lower()
            attr = "bitter" if "bitter" in raw_attr else ("flavour" if "flav" in raw_attr else ("aroma" if "aroma" in raw_attr else raw_attr))

            valid_additions.append({
                "recipe_id": recipe_id,
                "addition_order": len(valid_additions) + 1,
                "hop_key": hop_key,
                "amount_g": round(amount_g, 3),
                "amount_kg": round(amount_g / 1000.0, 6),
                "add_stage": (h.get("add") or "unknown").strip().lower(),
                "attribute": attr,
            })

        if not valid_additions:
            continue

        recipes.append({
            "recipe_id": recipe_id,
            "recipe_name": name,
            "style": infer_style(name, tagline),
            "abv": float(b["abv"]) if b.get("abv") is not None else None,
            "ibu": float(b["ibu"]) if b.get("ibu") is not None else None,
            "batch_volume_liters": vol_liters,
        })
        recipe_hops.extend(valid_additions)

    return (
        pd.DataFrame(recipes).sort_values("recipe_id").reset_index(drop=True),
        pd.DataFrame(recipe_hops).sort_values(["recipe_id", "addition_order"]).reset_index(drop=True),
    )


def _parse_num(val: str) -> float | None:
    val = (val or "").strip().replace(",", "")
    if not val or val in ("(D)", "(Z)", "(X)", "(NA)", "-"):
        return None
    try:
        return float(val)
    except ValueError:
        return None


@task(name="Build Harmonized Silver Hop Market Table")
def build_silver_hop_market(known_hop_keys: set[str]) -> pd.DataFrame:
    """
    Combine USDA annual production/area and Yakima Valley Hops annual prices into
    a single harmonized silver.hop_market table at (hop_key, year) granularity (2021-2025).
    """
    us_avg_prices: dict[int, float] = {}
    state_variety: dict[tuple[str, str, int], dict[str, float | None]] = {}
    valid_states = {"Idaho", "Oregon", "Washington"}

    for report_year in ["2023", "2024", "2025"]:
        csv_path = BRONZE_DIR / "usda" / report_year / "hops_all_tables.csv"
        rows = list(csv.reader(csv_path.read_text(encoding="latin-1").splitlines()))
        by_table: dict[str, list[list[str]]] = {}
        for r in rows:
            if r:
                by_table.setdefault(r[0], []).append(r)

        current_state = None
        for r in by_table.get("3", []):
            if len(r) >= 3 and r[1] == "d":
                label = r[2].strip()
                if label in ("Idaho", "Oregon", "Washington", "United States"):
                    current_state = label
                elif label.isdigit() and current_state == "United States":
                    p_val = _parse_num(r[6])
                    if p_val:
                        us_avg_prices[int(label)] = p_val

        for tid in ["1", "2", "4", "5", "6", "7"]:
            trows = by_table.get(tid, [])
            h_rows = [r[2:] for r in trows if len(r) > 2 and r[1] == "h" and any(r[2:])]
            if len(h_rows) < 2:
                continue
            col_map = []
            last_metric = ""
            for m_str, y_str in zip(h_rows[0][1:], h_rows[-1][1:]):
                if m_str.strip():
                    last_metric = m_str.strip().lower()
                col_map.append((last_metric, int(y_str.strip())) if y_str.strip().isdigit() else (None, None))

            current_state = None
            for r in trows:
                if len(r) < 3 or r[1] != "d":
                    continue
                label = r[2].strip()
                if not label:
                    continue
                if label in valid_states:
                    current_state = label
                    continue
                if label.startswith("United States") or label.lower().startswith(("total", "other")):
                    current_state = None
                    continue
                if not current_state:
                    continue

                hop_key = canonical_hop_name(label)
                if hop_key not in known_hop_keys:
                    continue
                for idx, (metric, yr) in enumerate(col_map):
                    if not metric or not yr or idx + 3 >= len(r):
                        continue
                    val = _parse_num(r[idx + 3])
                    rec = state_variety.setdefault((current_state, hop_key, yr), {"state": current_state, "hop_key": hop_key, "year": yr})
                    if "area" in metric:
                        rec["area_acres"] = val
                    elif "production" in metric:
                        rec["production_1000_lbs"] = val

    df_sv = pd.DataFrame(list(state_variety.values())).sort_values(["state", "hop_key", "year"])
    for col in ["area_acres", "production_1000_lbs"]:
        df_sv[col] = df_sv.groupby(["state", "hop_key"])[col].transform(lambda s: s.interpolate(method="linear").bfill().ffill())
        df_sv[col] = df_sv.groupby("hop_key")[col].transform(lambda s: s.fillna(s.median())).fillna(df_sv[col].median())

    df_usda_yearly = (
        df_sv.groupby(["hop_key", "year"], as_index=False)[["area_acres", "production_1000_lbs"]]
        .sum()
    )
    df_usda_yearly["area_ha"] = (df_usda_yearly["area_acres"] * ACRE_TO_HA).round(2)
    df_usda_yearly["production_tonnes"] = (df_usda_yearly["production_1000_lbs"] * 1000.0 * LB_TO_KG / 1000.0).round(3)

    products = json.loads((BRONZE_DIR / "yakima_valley_hops" / "products.json").read_text(encoding="utf-8"))
    price_rows = []
    for p in products:
        ptype = (p.get("product_type") or "").lower()
        if "pellet" not in ptype and "cone" not in ptype:
            continue
        hop_key = canonical_hop_name(p.get("title", ""))
        if hop_key not in known_hop_keys:
            continue
        for v in p.get("variants", []):
            m_yr = re.search(r"\b(202[1-6])\b", v.get("title") or "")
            grams = float(v.get("grams") or 0.0)
            price_usd = float(v.get("price") or 0.0)
            if not m_yr or grams <= 0 or price_usd <= 0:
                continue
            usd_per_lb = ((price_usd / grams) * 1000.0) * LB_TO_KG
            if 2.0 <= usd_per_lb <= 45.0:
                price_rows.append({"hop_key": hop_key, "year": int(m_yr.group(1)), "price_usd_per_lb": usd_per_lb})

    df_prices = pd.DataFrame(price_rows).groupby(["hop_key", "year"], as_index=False)["price_usd_per_lb"].median()

    target_years = [2021, 2022, 2023, 2024, 2025]
    grid = pd.MultiIndex.from_product([sorted(known_hop_keys), target_years], names=["hop_key", "year"]).to_frame().reset_index(drop=True)
    df_market = grid.merge(df_usda_yearly[["hop_key", "year", "area_ha", "production_tonnes"]], on=["hop_key", "year"], how="left")
    df_market = df_market.merge(df_prices, on=["hop_key", "year"], how="left")

    for col in ["area_ha", "production_tonnes"]:
        df_market[col] = df_market.groupby("hop_key")[col].transform(lambda s: s.interpolate(method="linear").bfill().ffill())

    base_us_price = us_avg_prices.get(2025, 5.38)
    hop_base_price = df_prices.groupby("hop_key")["price_usd_per_lb"].median().to_dict()
    global_median_price = float(df_prices["price_usd_per_lb"].median())

    def resolve_price_usd_lb(row):
        if pd.notna(row["price_usd_per_lb"]):
            return float(row["price_usd_per_lb"])
        ref = hop_base_price.get(row["hop_key"], global_median_price)
        return ref * (us_avg_prices.get(int(row["year"]), base_us_price) / base_us_price)

    df_market["price_usd_per_lb"] = df_market.apply(resolve_price_usd_lb, axis=1).round(2)
    df_market["price_eur_per_kg"] = ((df_market["price_usd_per_lb"] / LB_TO_KG) * USD_TO_EUR).round(2)
    df_market["price_eur_per_tonne"] = (df_market["price_eur_per_kg"] * 1000.0).round(2)

    return df_market.sort_values(["hop_key", "year"]).reset_index(drop=True)


@task(name="Load Silver Tables to PostgreSQL")
def load_silver_tables(tables: dict[str, pd.DataFrame]) -> None:
    """Idempotently recreate silver schema and load all normalized Silver DataFrames."""
    engine = create_engine(DATABASE_URL)
    with engine.begin() as conn:
        conn.execute(text("DROP SCHEMA IF EXISTS silver CASCADE;"))
        conn.execute(text("CREATE SCHEMA silver;"))
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS gold;"))

    for table_name, df in tables.items():
        df.to_sql(table_name, engine, schema="silver", if_exists="replace", index=False)
        print(f"[Silver] Loaded silver.{table_name:20s} -> {len(df):5d} rows")


@flow(name="Silver Layer Transformation Flow", log_prints=True)
def run_silver_transformation() -> None:
    """Build all normalized Silver tables from Bronze files and load idempotently into PostgreSQL silver schema."""
    df_hops = build_silver_hops()
    known_hop_keys = set(df_hops["hop_key"].unique())

    df_substitutions = build_silver_hop_substitutions(df_hops, top_k=5)
    df_hop_market = build_silver_hop_market(known_hop_keys)
    df_recipes, df_recipe_hops = build_silver_recipes_and_hops(known_hop_keys)

    load_silver_tables({
        "hops": df_hops,
        "hop_substitutions": df_substitutions,
        "hop_market": df_hop_market,
        "recipes": df_recipes,
        "recipe_hops": df_recipe_hops,
    })


if __name__ == "__main__":
    run_silver_transformation()
