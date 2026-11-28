"""
Data Quality & Specification Compliance Tests for Bronze -> Silver ETL Jobs.

Covers the 3 ETL tests specified in the project specification for Bronze/Silver:
1. Betöltés (Loading) Test:
   "Beolvasási rekord-konzisztencia ellenőrzése. A cél megbizonyosodni arról,
    hogy minden recepthez generálódott legalább egy komló-tételsor."
2. Tisztítás (Cleaning) Test:
   "Ismeretlen vagy árva komlórekordok kiszűrése."
   (+ Komlófajták tisztítása, hiányzó kémiai értékek kezelése, komlóhelyettesítési tábla előállítása)
3. Normalizálás (Normalization) Test:
   "Ellenőrizzük, hogy az adatok a mértékegység konverziók után is a megengedett tartományokban maradtak."
"""

import sys
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import DATABASE_URL


@pytest.fixture(scope="module")
def db_conn():
    engine = create_engine(DATABASE_URL)
    with engine.connect() as conn:
        yield conn


def test_1_loading_recipe_hop_consistency(db_conn):
    """
    Specifikáció - Betöltés teszt:
    Minden betöltött recepthez (silver.recipes) generálódott legalább egy
    komló-tételsor (silver.recipe_hops).
    """
    recipe_count = db_conn.execute(text("SELECT COUNT(*) FROM silver.recipes")).scalar()
    assert recipe_count > 300, f"Expected >300 recipes, got {recipe_count}"

    recipes_without_hops = db_conn.execute(
        text("""
            SELECT r.recipe_id, r.recipe_name
            FROM silver.recipes r
            LEFT JOIN silver.recipe_hops rh ON r.recipe_id = rh.recipe_id
            WHERE rh.recipe_id IS NULL
        """)
    ).fetchall()

    assert len(recipes_without_hops) == 0, (
        f"Found recipes without any hop addition rows: {recipes_without_hops}"
    )


def test_2_cleaning_no_orphan_or_unknown_hops_and_substitutions_ready(db_conn):
    """
    Specifikáció - Tisztítás teszt:
    1. Ismeretlen vagy árva komlórekordok kiszűrése (minden hop_key a recipe_hops,
       hop_market és hop_substitutions táblákban létezik a silver.hops-ban).
    2. Nincs hiányzó (NULL vagy <= 0) kémiai sav/olaj érték a silver.hops táblában.
    3. Előállt a komlóhelyettesítési tábla (silver.hop_substitutions).
    """
    for table, col in [
        ("recipe_hops", "hop_key"),
        ("hop_market", "hop_key"),
        ("hop_substitutions", "source_hop_key"),
        ("hop_substitutions", "substitute_hop_key"),
    ]:
        orphans = db_conn.execute(
            text(f"""
                SELECT DISTINCT t.{col}
                FROM silver.{table} t
                LEFT JOIN silver.hops h ON t.{col} = h.hop_key
                WHERE h.hop_key IS NULL
            """)
        ).fetchall()
        assert len(orphans) == 0, f"Orphan hop keys found in silver.{table}.{col}: {orphans}"

    missing_chemistry = db_conn.execute(
        text("""
            SELECT COUNT(*)
            FROM silver.hops
            WHERE avg_alpha IS NULL OR avg_alpha <= 0
               OR avg_beta IS NULL OR avg_beta <= 0
               OR avg_oil IS NULL OR avg_oil <= 0
               OR avg_cohumulone IS NULL OR avg_cohumulone <= 0
        """)
    ).scalar()
    assert missing_chemistry == 0, f"Found {missing_chemistry} hops with missing/zero chemical values"

    sub_count = db_conn.execute(text("SELECT COUNT(*) FROM silver.hop_substitutions")).scalar()
    hop_count = db_conn.execute(text("SELECT COUNT(*) FROM silver.hops")).scalar()
    assert sub_count == hop_count * 5, f"Expected {hop_count * 5} substitution pairs, got {sub_count}"


def test_3_normalization_unit_and_currency_ranges(db_conn):
    """
    Specifikáció - Normalizálás teszt:
    Ellenőrizzük, hogy az adatok a mértékegység- és pénznem-konverziók
    (g -> kg, acres -> ha, 1000 lbs -> tonnes, USD/lb -> EUR/kg) és az interpoláció után is
    a megengedett, fizikailag és piacilag reális tartományokban maradtak.
    """
    invalid_recipe_amounts = db_conn.execute(
        text("""
            SELECT COUNT(*)
            FROM silver.recipe_hops
            WHERE amount_g <= 0 OR amount_kg <= 0 OR amount_kg > 5.0
               OR ABS(amount_g / 1000.0 - amount_kg) > 0.0001
        """)
    ).scalar()
    assert invalid_recipe_amounts == 0, f"Found {invalid_recipe_amounts} out-of-range recipe hop amounts"

    invalid_market = db_conn.execute(
        text("""
            SELECT COUNT(*)
            FROM silver.hop_market
            WHERE price_usd_per_lb < 2.0 OR price_usd_per_lb > 45.0
               OR price_eur_per_kg < 4.0 OR price_eur_per_kg > 100.0
               OR year NOT BETWEEN 2021 AND 2025
               OR (area_ha IS NOT NULL AND (area_ha <= 0 OR area_ha > 50000))
               OR (production_tonnes IS NOT NULL AND (production_tonnes <= 0 OR production_tonnes > 100000))
        """)
    ).scalar()
    assert invalid_market == 0, f"Found {invalid_market} out-of-range hop_market records"
