"""Transformation : zone raw (S3) -> zone staging (MySQL).

Lit un snapshot brut depuis S3, l'aplatit en une ligne par station (jointure
status + information), calcule des features (taux de remplissage, index
géospatial H3, features temporelles), puis insère le tout dans MySQL.

Usage :
    python -m veliblake.transform_to_staging                # dernier snapshot du bucket
    python -m veliblake.transform_to_staging --s3-key <clé> # snapshot précis
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime

import h3
import pandas as pd

from . import config

TABLE = "station_status"

# Résolution H3 : 9 ≈ hexagones de ~170 m de côté, adapté à la densité des stations.
H3_RESOLUTION = 9


def get_latest_s3_key(s3) -> str:
    """Renvoie la clé du snapshot le plus récent dans le bucket raw."""
    resp = s3.list_objects_v2(Bucket=config.S3_RAW_BUCKET, Prefix="velib/status/")
    contents = resp.get("Contents", [])
    if not contents:
        raise RuntimeError(
            f"Aucun snapshot dans s3://{config.S3_RAW_BUCKET}/velib/status/. "
            "Lance d'abord 'python -m veliblake.ingest_velib'."
        )
    return max(contents, key=lambda o: o["LastModified"])["Key"]


def load_snapshot(s3, key: str) -> dict:
    """Télécharge et parse un snapshot JSON depuis S3."""
    obj = s3.get_object(Bucket=config.S3_RAW_BUCKET, Key=key)
    return json.loads(obj["Body"].read())


def _bike_types(types: list[dict] | None) -> tuple[int, int]:
    """Extrait (mécaniques, électriques) de la liste num_bikes_available_types."""
    mechanical = ebike = 0
    for item in types or []:
        mechanical += item.get("mechanical", 0)
        ebike += item.get("ebike", 0)
    return mechanical, ebike


def flatten(snapshot: dict) -> pd.DataFrame:
    """Aplatit un snapshot en un DataFrame : une ligne par station + features."""
    status = snapshot["station_status"]["data"]["stations"]
    info = snapshot["station_information"]["data"]["stations"]

    # Timestamp du snapshot -> features temporelles (communes à toutes les stations).
    fetched_at = datetime.fromisoformat(snapshot["fetched_at"])
    snapshot_ts = int(fetched_at.timestamp())
    hour = fetched_at.hour
    day_of_week = fetched_at.weekday()  # lundi=0
    is_weekend = int(day_of_week >= 5)

    df_status = pd.DataFrame(status)
    df_info = pd.DataFrame(info)[["station_id", "name", "lat", "lon", "capacity"]]

    df = df_status.merge(df_info, on="station_id", how="inner")

    # Types de vélos (méca / élec).
    types = df["num_bikes_available_types"].apply(_bike_types)
    df["num_mechanical"] = types.apply(lambda t: t[0])
    df["num_ebike"] = types.apply(lambda t: t[1])

    # Features géo + remplissage.
    df["fill_ratio"] = df.apply(
        lambda r: round(r["num_bikes_available"] / r["capacity"], 4) if r["capacity"] else None,
        axis=1,
    )
    df["h3_index"] = df.apply(
        lambda r: h3.latlng_to_cell(r["lat"], r["lon"], H3_RESOLUTION), axis=1
    )

    # Features temporelles + snapshot.
    df["snapshot_ts"] = snapshot_ts
    df["hour"] = hour
    df["day_of_week"] = day_of_week
    df["is_weekend"] = is_weekend

    cols = [
        "station_id", "stationCode", "name", "lat", "lon", "capacity",
        "num_bikes_available", "num_mechanical", "num_ebike", "num_docks_available",
        "fill_ratio", "h3_index",
        "is_installed", "is_renting", "is_returning",
        "snapshot_ts", "hour", "day_of_week", "is_weekend",
    ]
    return df[cols]


def ensure_table(conn) -> None:
    """Crée la table staging si elle n'existe pas."""
    ddl = f"""
    CREATE TABLE IF NOT EXISTS {TABLE} (
        id INT AUTO_INCREMENT PRIMARY KEY,
        station_id BIGINT NOT NULL,
        station_code VARCHAR(20),
        name VARCHAR(255),
        lat DOUBLE NOT NULL,
        lon DOUBLE NOT NULL,
        capacity INT,
        num_bikes_available INT NOT NULL,
        num_mechanical INT,
        num_ebike INT,
        num_docks_available INT,
        fill_ratio FLOAT,
        h3_index VARCHAR(20),
        is_installed TINYINT,
        is_renting TINYINT,
        is_returning TINYINT,
        snapshot_ts BIGINT NOT NULL,
        hour TINYINT,
        day_of_week TINYINT,
        is_weekend TINYINT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        UNIQUE KEY uniq_station_snapshot (station_id, snapshot_ts)
    )
    """
    cur = conn.cursor()
    cur.execute(ddl)
    conn.commit()
    cur.close()


def insert_rows(conn, df: pd.DataFrame) -> int:
    """Insère les lignes en batch. INSERT IGNORE -> idempotent sur (station, snapshot)."""
    sql = f"""
    INSERT IGNORE INTO {TABLE}
        (station_id, station_code, name, lat, lon, capacity,
         num_bikes_available, num_mechanical, num_ebike, num_docks_available,
         fill_ratio, h3_index, is_installed, is_renting, is_returning,
         snapshot_ts, hour, day_of_week, is_weekend)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    # None-safe : pandas peut produire des NaN -> on convertit en None pour MySQL.
    rows = [tuple(None if pd.isna(v) else v for v in row) for row in df.itertuples(index=False)]
    cur = conn.cursor()
    cur.executemany(sql, rows)
    conn.commit()
    inserted = cur.rowcount
    cur.close()
    return inserted


def transform_to_staging(s3_key: str | None = None) -> dict:
    """Pipeline raw -> staging complet pour un snapshot."""
    s3 = config.s3_client()
    key = s3_key or get_latest_s3_key(s3)
    print(f"[staging] snapshot source : s3://{config.S3_RAW_BUCKET}/{key}")

    snapshot = load_snapshot(s3, key)
    df = flatten(snapshot)
    print(f"[staging] {len(df)} stations aplaties ({df['num_bikes_available'].sum()} vélos)")

    conn = config.mysql_connection()
    try:
        ensure_table(conn)
        inserted = insert_rows(conn, df)
        print(f"[staging] {inserted} lignes insérées dans MySQL.{TABLE}")
    finally:
        conn.close()

    return {"s3_key": key, "stations": len(df), "inserted": inserted}


def main() -> None:
    parser = argparse.ArgumentParser(description="Transformation raw (S3) -> staging (MySQL)")
    parser.add_argument("--s3-key", default=None, help="Clé S3 précise (défaut : dernier snapshot)")
    args = parser.parse_args()
    transform_to_staging(s3_key=args.s3_key)


if __name__ == "__main__":
    main()
