"""
Data Quality & Specification Compliance Tests for Silver -> Gold (Kimball Star Schema) ETL Jobs.

Covers the 2 Gold DWH tests specified in the project specification:
4. DWH betöltés (DWH Loading) Test:
   "Dimenziók surrogate kulcsainak egyediségi tesztje."
5. Aggregálás (Aggregation) Test:
   "Az összetevők tételköltségeinek összege megegyezik a recept összesített költségével."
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


def test_4_dwh_dimension_surrogate_key_uniqueness(db_conn):
    """
    Specifikáció - DWH betöltés teszt:
    Dimenziók surrogate kulcsainak (time_sk, hop_sk, recipe_sk, substitution_sk)
    egyediségi és NULL-mentességi tesztje, valamint a ténytáblák FK hivatkozásainak érvényessége.
    """
    dimensions = [
        ("dim_time", "time_sk"),
        ("dim_hop", "hop_sk"),
        ("dim_recipe", "recipe_sk"),
        ("dim_hop_substitution", "substitution_sk"),
    ]

    for table, sk_col in dimensions:
        total, distinct_sk, nulls = db_conn.execute(
            text(f"""
                SELECT COUNT(*), COUNT(DISTINCT {sk_col}),
                       SUM(CASE WHEN {sk_col} IS NULL THEN 1 ELSE 0 END)
                FROM gold.{table}
            """)
        ).fetchone()

        assert total > 0, f"gold.{table} is empty"
        assert nulls == 0, f"Found {nulls} NULL surrogate keys in gold.{table}.{sk_col}"
        assert total == distinct_sk, (
            f"Duplicate surrogate keys in gold.{table}.{sk_col}: total={total}, distinct={distinct_sk}"
        )

    # Referential integrity: every FK in fact_hop_market and fact_beer_cost resolves to a valid dimension SK
    broken_market_fks = db_conn.execute(
        text("""
            SELECT COUNT(*)
            FROM gold.fact_hop_market fm
            LEFT JOIN gold.dim_time t ON fm.time_sk = t.time_sk
            LEFT JOIN gold.dim_hop h ON fm.hop_sk = h.hop_sk
            WHERE t.time_sk IS NULL OR h.hop_sk IS NULL
        """)
    ).scalar()
    assert broken_market_fks == 0, f"Found {broken_market_fks} broken FK references in gold.fact_hop_market"

    broken_cost_fks = db_conn.execute(
        text("""
            SELECT COUNT(*)
            FROM gold.fact_beer_cost fc
            LEFT JOIN gold.dim_time t ON fc.time_sk = t.time_sk
            LEFT JOIN gold.dim_recipe r ON fc.recipe_sk = r.recipe_sk
            LEFT JOIN gold.dim_hop h ON fc.hop_sk = h.hop_sk
            LEFT JOIN gold.dim_hop sub ON fc.recommended_substitute_hop_sk = sub.hop_sk
            WHERE t.time_sk IS NULL OR r.recipe_sk IS NULL OR h.hop_sk IS NULL OR sub.hop_sk IS NULL
        """)
    ).scalar()
    assert broken_cost_fks == 0, f"Found {broken_cost_fks} broken FK references in gold.fact_beer_cost"


def test_5_aggregation_recipe_item_costs_equal_total_cost(db_conn):
    """
    Specifikáció - Aggregálás teszt:
    Az összetevők tételköltségeinek összege (SUM(hop_cost_eur)) minden receptre és évre
    pontosan megegyezik a recept összesített költségével (recipe_total_cost_eur),
    és az előszámított komlóhelyettesítési megtakarítások (potential_savings_eur) konzisztensek.
    """
    mismatched_recipes = db_conn.execute(
        text("""
            SELECT time_sk, recipe_sk,
                   ROUND(SUM(hop_cost_eur)::numeric, 4) AS sum_item_costs,
                   ROUND(MAX(recipe_total_cost_eur)::numeric, 4) AS recipe_total
            FROM gold.fact_beer_cost
            GROUP BY time_sk, recipe_sk
            HAVING ABS(SUM(hop_cost_eur) - MAX(recipe_total_cost_eur)) > 0.0001
                OR MIN(recipe_total_cost_eur) != MAX(recipe_total_cost_eur)
        """)
    ).fetchall()

    assert len(mismatched_recipes) == 0, (
        f"Found {len(mismatched_recipes)} recipes where item cost sum != recipe_total_cost_eur: {mismatched_recipes[:5]}"
    )

    invalid_savings = db_conn.execute(
        text("""
            SELECT COUNT(*)
            FROM gold.fact_beer_cost
            WHERE potential_savings_eur < 0
               OR ABS((hop_cost_eur - substitute_cost_eur) - potential_savings_eur) > 0.0001
               OR flavor_risk_score < 0 OR flavor_risk_score > 1
        """)
    ).scalar()
    assert invalid_savings == 0, f"Found {invalid_savings} inconsistent substitution savings/risk rows"
