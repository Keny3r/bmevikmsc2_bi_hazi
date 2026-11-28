import sys
from pathlib import Path

import pandas as pd
from prefect import flow, task
from sqlalchemy import create_engine, text

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import DATABASE_URL


@task(name="Build Gold Dimensions")
def build_gold_dimensions() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """
    Build Kimball Star Schema dimension tables with surrogate keys:
    - gold.dim_time (time_sk, year)
    - gold.dim_hop (hop_sk, hop_key, hop_name, country, brewing_purpose, avg_alpha, avg_beta, ...)
    - gold.dim_recipe (recipe_sk, recipe_nk, recipe_name, style, abv, ibu, batch_volume_liters)
    - gold.dim_hop_substitution (substitution_sk, source_hop_sk, source_hop_name, substitute_hop_sk, substitute_hop_name, rank, similarity_score, flavor_risk_score, alpha_diff)
    """
    engine = create_engine(DATABASE_URL)

    df_hops = pd.read_sql("SELECT * FROM silver.hops ORDER BY hop_key", engine)
    df_hops.insert(0, "hop_sk", range(1, len(df_hops) + 1))

    df_recipes = pd.read_sql("SELECT * FROM silver.recipes ORDER BY recipe_id", engine)
    df_recipes = df_recipes.rename(columns={"recipe_id": "recipe_nk"})
    df_recipes.insert(0, "recipe_sk", range(1, len(df_recipes) + 1))

    years = sorted(pd.read_sql("SELECT DISTINCT year FROM silver.hop_market ORDER BY year", engine)["year"].tolist())
    df_time = pd.DataFrame({
        "time_sk": range(1, len(years) + 1),
        "year": years,
    })

    hop_key_to_sk = dict(zip(df_hops["hop_key"], df_hops["hop_sk"]))
    hop_key_to_name = dict(zip(df_hops["hop_key"], df_hops["hop_name"]))

    df_subs = pd.read_sql("SELECT * FROM silver.hop_substitutions ORDER BY source_hop_key, rank", engine)
    df_subs["source_hop_sk"] = df_subs["source_hop_key"].map(hop_key_to_sk)
    df_subs["source_hop_name"] = df_subs["source_hop_key"].map(hop_key_to_name)
    df_subs["substitute_hop_sk"] = df_subs["substitute_hop_key"].map(hop_key_to_sk)
    df_subs["substitute_hop_name"] = df_subs["substitute_hop_key"].map(hop_key_to_name)
    df_subs["flavor_risk_score"] = (1.0 - df_subs["similarity_score"]).round(4)

    df_subs = df_subs[[
        "source_hop_sk",
        "source_hop_name",
        "substitute_hop_sk",
        "substitute_hop_name",
        "rank",
        "similarity_score",
        "flavor_risk_score",
        "alpha_diff",
    ]].copy()
    df_subs.insert(0, "substitution_sk", range(1, len(df_subs) + 1))

    return df_time, df_hops, df_recipes, df_subs


@task(name="Build Gold Fact Hop Market")
def build_fact_hop_market(df_time: pd.DataFrame, df_hops: pd.DataFrame) -> pd.DataFrame:
    """
    Build gold.fact_hop_market (Komló Piac ténytábla) at (time_sk, hop_sk) grain,
    enriched with Power BI ready YoY % change columns for area, production, and price.
    """
    engine = create_engine(DATABASE_URL)
    time_map = dict(zip(df_time["year"], df_time["time_sk"]))
    hop_map = dict(zip(df_hops["hop_key"], df_hops["hop_sk"]))

    df_market = pd.read_sql("SELECT * FROM silver.hop_market ORDER BY hop_key, year", engine)
    df_market["time_sk"] = df_market["year"].map(time_map)
    df_market["hop_sk"] = df_market["hop_key"].map(hop_map)

    # Precompute YoY % changes per hop variety for the Power BI Risk Analysis page
    df_market["area_yoy_change_pct"] = (
        df_market.groupby("hop_sk")["area_ha"].pct_change(fill_method=None) * 100.0
    ).round(2)
    df_market["production_yoy_change_pct"] = (
        df_market.groupby("hop_sk")["production_tonnes"].pct_change(fill_method=None) * 100.0
    ).round(2)
    df_market["price_yoy_change_pct"] = (
        df_market.groupby("hop_sk")["price_eur_per_kg"].pct_change(fill_method=None) * 100.0
    ).round(2)

    df_market = df_market.sort_values(["time_sk", "hop_sk"]).reset_index(drop=True)
    df_fact_market = df_market[[
        "time_sk",
        "hop_sk",
        "area_ha",
        "production_tonnes",
        "price_eur_per_kg",
        "price_eur_per_tonne",
        "area_yoy_change_pct",
        "production_yoy_change_pct",
        "price_yoy_change_pct",
    ]].copy()
    df_fact_market.insert(0, "market_fact_sk", range(1, len(df_fact_market) + 1))
    return df_fact_market


@task(name="Build Gold Fact Beer Cost")
def build_fact_beer_cost(
    df_time: pd.DataFrame,
    df_hops: pd.DataFrame,
    df_recipes: pd.DataFrame,
    df_subs: pd.DataFrame,
    df_fact_market: pd.DataFrame,
) -> pd.DataFrame:
    """
    Build gold.fact_beer_cost (Sörköltség ténytábla):
    Recipe ingredient line costs per year + precomputed cost savings and flavor risk metrics
    along the most similar cheaper hop substitute, plus readable substitute name & recipe totals for Power BI.
    """
    engine = create_engine(DATABASE_URL)
    hop_map = dict(zip(df_hops["hop_key"], df_hops["hop_sk"]))
    hop_sk_to_name = dict(zip(df_hops["hop_sk"], df_hops["hop_name"]))
    recipe_map = dict(zip(df_recipes["recipe_nk"], df_recipes["recipe_sk"]))

    price_lookup = dict(
        zip(
            zip(df_fact_market["time_sk"], df_fact_market["hop_sk"]),
            df_fact_market["price_eur_per_kg"],
        )
    )

    subs_by_source: dict[int, list[tuple[int, float, float]]] = {}
    for row in df_subs.itertuples(index=False):
        subs_by_source.setdefault(int(row.source_hop_sk), []).append(
            (int(row.substitute_hop_sk), float(row.similarity_score), float(row.alpha_diff))
        )

    df_recipe_hops = pd.read_sql("SELECT * FROM silver.recipe_hops ORDER BY recipe_id, addition_order", engine)
    df_recipe_hops["recipe_sk"] = df_recipe_hops["recipe_id"].map(recipe_map)
    df_recipe_hops["hop_sk"] = df_recipe_hops["hop_key"].map(hop_map)

    cost_rows = []
    for time_row in df_time.itertuples(index=False):
        t_sk = int(time_row.time_sk)
        for rh in df_recipe_hops.itertuples(index=False):
            r_sk = int(rh.recipe_sk)
            h_sk = int(rh.hop_sk)
            amt_kg = float(rh.amount_kg)
            amt_g = float(rh.amount_g)
            unit_price = float(price_lookup[(t_sk, h_sk)])
            line_cost_eur = round(amt_kg * unit_price, 4)

            best_sub_sk = h_sk
            best_sub_sim = 1.0
            best_sub_alpha_diff = 0.0
            best_sub_price = unit_price

            for cand_sk, sim_score, a_diff in subs_by_source.get(h_sk, []):
                cand_price = float(price_lookup[(t_sk, cand_sk)])
                if cand_price < unit_price:
                    best_sub_sk = cand_sk
                    best_sub_sim = sim_score
                    best_sub_alpha_diff = a_diff
                    best_sub_price = cand_price
                    break

            sub_cost_eur = round(amt_kg * best_sub_price, 4)
            savings_eur = round(max(0.0, line_cost_eur - sub_cost_eur), 4)
            savings_pct = round((savings_eur / line_cost_eur) * 100.0, 2) if line_cost_eur > 0 else 0.0
            flavor_risk = round(1.0 - best_sub_sim, 4)

            cost_rows.append({
                "time_sk": t_sk,
                "recipe_sk": r_sk,
                "hop_sk": h_sk,
                "original_hop_name": hop_sk_to_name[h_sk],
                "recommended_substitute_hop_sk": best_sub_sk,
                "recommended_substitute_hop_name": hop_sk_to_name[best_sub_sk],
                "is_substituted": best_sub_sk != h_sk,
                "addition_order": int(rh.addition_order),
                "add_stage": rh.add_stage,
                "attribute": rh.attribute,
                "amount_g": amt_g,
                "amount_kg": amt_kg,
                "unit_price_eur_per_kg": unit_price,
                "substitute_unit_price_eur_per_kg": best_sub_price,
                "hop_cost_eur": line_cost_eur,
                "substitute_cost_eur": sub_cost_eur,
                "potential_savings_eur": savings_eur,
                "potential_savings_pct": savings_pct,
                "similarity_score": best_sub_sim,
                "flavor_risk_score": flavor_risk,
                "alpha_diff": best_sub_alpha_diff,
            })

    df_fact_cost = pd.DataFrame(cost_rows)
    df_fact_cost["recipe_total_cost_eur"] = (
        df_fact_cost.groupby(["time_sk", "recipe_sk"])["hop_cost_eur"]
        .transform("sum")
        .round(4)
    )
    df_fact_cost["recipe_substituted_total_cost_eur"] = (
        df_fact_cost.groupby(["time_sk", "recipe_sk"])["substitute_cost_eur"]
        .transform("sum")
        .round(4)
    )
    df_fact_cost["recipe_total_savings_eur"] = (
        df_fact_cost.groupby(["time_sk", "recipe_sk"])["potential_savings_eur"]
        .transform("sum")
        .round(4)
    )
    df_fact_cost.insert(0, "beer_cost_fact_sk", range(1, len(df_fact_cost) + 1))
    return df_fact_cost


@task(name="Load Gold Star Schema to PostgreSQL")
def load_gold_tables(tables: dict[str, pd.DataFrame]) -> None:
    """Idempotently recreate gold schema and load all Star Schema dimensions and facts."""
    engine = create_engine(DATABASE_URL)
    with engine.begin() as conn:
        conn.execute(text("DROP SCHEMA IF EXISTS gold CASCADE;"))
        conn.execute(text("CREATE SCHEMA gold;"))

    for table_name, df in tables.items():
        df.to_sql(table_name, engine, schema="gold", if_exists="replace", index=False)
        print(f"[Gold] Loaded gold.{table_name:22s} -> {len(df):5d} rows")


@flow(name="Gold Layer Star Schema Flow", log_prints=True)
def run_gold_loading() -> None:
    df_time, df_hops, df_recipes, df_subs = build_gold_dimensions()
    df_fact_market = build_fact_hop_market(df_time, df_hops)
    df_fact_cost = build_fact_beer_cost(df_time, df_hops, df_recipes, df_subs, df_fact_market)

    load_gold_tables({
        "dim_time": df_time,
        "dim_hop": df_hops,
        "dim_recipe": df_recipes,
        "dim_hop_substitution": df_subs,
        "fact_hop_market": df_fact_market,
        "fact_beer_cost": df_fact_cost,
    })


if __name__ == "__main__":
    run_gold_loading()
