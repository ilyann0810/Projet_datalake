"""Transformation : zone staging (MySQL) -> zone curated (Elasticsearch).

Récupère l'état le plus récent de chaque station depuis MySQL, et l'indexe dans
Elasticsearch sous forme d'un document par station, avec un champ geo_point pour
les requêtes de proximité (endpoint /nearby). Le champ de prédiction est prévu
dans le mapping et sera rempli par le modèle à l'étape suivante.

Usage :
    python -m veliblake.transform_to_curated
"""

from __future__ import annotations

from datetime import datetime, timezone

from elasticsearch import helpers

from . import config, predict

INDEX = config.ES_CURATED_INDEX

# Mapping explicite : on force geo_point (sinon ES ne saurait pas faire de requête géo).
MAPPING = {
    "mappings": {
        "properties": {
            "station_id": {"type": "long"},
            "station_code": {"type": "keyword"},
            "name": {"type": "text", "fields": {"raw": {"type": "keyword"}}},
            "location": {"type": "geo_point"},
            "capacity": {"type": "integer"},
            "num_bikes_available": {"type": "integer"},
            "num_mechanical": {"type": "integer"},
            "num_ebike": {"type": "integer"},
            "num_docks_available": {"type": "integer"},
            "fill_ratio": {"type": "float"},
            "h3_index": {"type": "keyword"},
            "snapshot_ts": {"type": "date", "format": "epoch_second"},
            "hour": {"type": "integer"},
            "day_of_week": {"type": "integer"},
            "is_weekend": {"type": "integer"},
            # Enrichissement modèle :
            "expected_demand": {"type": "float"},   # demande réseau attendue (contexte horaire)
            "depletion_risk": {"type": "float"},    # 0-1 : risque que la station se vide
        }
    }
}


def ensure_index(es, recreate: bool = False) -> None:
    """Crée l'index avec le bon mapping. recreate=True le supprime d'abord."""
    if recreate and es.indices.exists(index=INDEX):
        es.indices.delete(index=INDEX)
    if not es.indices.exists(index=INDEX):
        es.indices.create(index=INDEX, body=MAPPING)
        print(f"[curated] index '{INDEX}' créé")


def fetch_latest_staging() -> list[dict]:
    """Lit l'état le plus récent de chaque station depuis MySQL (dernier snapshot)."""
    conn = config.mysql_connection()
    try:
        cur = conn.cursor(dictionary=True)
        # On prend uniquement le snapshot le plus récent présent en base.
        cur.execute(
            """
            SELECT * FROM station_status
            WHERE snapshot_ts = (SELECT MAX(snapshot_ts) FROM station_status)
            """
        )
        rows = cur.fetchall()
        cur.close()
        return rows
    finally:
        conn.close()


def to_es_doc(row: dict, expected_demand: float, demand_norm: float) -> dict:
    """Transforme une ligne staging en document Elasticsearch (action bulk)."""
    return {
        "_index": INDEX,
        "_id": row["station_id"],  # 1 doc par station -> upsert de l'état courant
        "_source": {
            "station_id": row["station_id"],
            "station_code": row["station_code"],
            "name": row["name"],
            "location": {"lat": row["lat"], "lon": row["lon"]},
            "capacity": row["capacity"],
            "num_bikes_available": row["num_bikes_available"],
            "num_mechanical": row["num_mechanical"],
            "num_ebike": row["num_ebike"],
            "num_docks_available": row["num_docks_available"],
            "fill_ratio": row["fill_ratio"],
            "h3_index": row["h3_index"],
            "snapshot_ts": row["snapshot_ts"],
            "hour": row["hour"],
            "day_of_week": row["day_of_week"],
            "is_weekend": row["is_weekend"],
            "expected_demand": round(expected_demand, 1),
            "depletion_risk": predict.depletion_risk(row["fill_ratio"], demand_norm),
        },
    }


def transform_to_curated(recreate_index: bool = False) -> dict:
    """Pipeline staging -> curated complet."""
    es = config.es_client()
    ensure_index(es, recreate=recreate_index)

    rows = fetch_latest_staging()
    if not rows:
        raise RuntimeError("Aucune donnée en staging. Lance d'abord transform_to_staging.")

    # Demande attendue calculée une fois pour le contexte horaire du snapshot.
    snapshot_dt = datetime.fromtimestamp(rows[0]["snapshot_ts"], tz=timezone.utc)
    demand, demand_norm = predict.demand_context(snapshot_dt)
    print(f"[curated] demande attendue={demand:.0f} (norm={demand_norm:.2f}) @ {snapshot_dt:%H}h")

    actions = [to_es_doc(r, demand, demand_norm) for r in rows]
    success, errors = helpers.bulk(es, actions, stats_only=False)
    es.indices.refresh(index=INDEX)

    count = es.count(index=INDEX)["count"]
    print(f"[curated] {success} stations indexées dans ES '{INDEX}' (total index : {count})")
    return {"indexed": success, "errors": errors, "index_count": count}


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Transformation staging (MySQL) -> curated (ES)")
    parser.add_argument(
        "--recreate-index", action="store_true",
        help="Supprime et recrée l'index (à utiliser si le mapping a changé).",
    )
    args = parser.parse_args()
    transform_to_curated(recreate_index=args.recreate_index)
