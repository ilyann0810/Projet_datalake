"""Ingestion à la demande, en deux versions pour le niveau avancé.

process_slow/insert_slow : boucle python + un commit par ligne, c'est la
version de référence. process_fast/insert_fast : calculs vectorisés
(numpy + numba) et un seul INSERT multi-lignes. Les deux produisent
exactement les mêmes lignes en base, seule la vitesse change.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone

import h3
import numpy as np
from numba import njit

from . import config

TABLE = "ingest_staging"
H3_RESOLUTION = 9


def ensure_table(conn) -> None:
    ddl = f"""
    CREATE TABLE IF NOT EXISTS {TABLE} (
        id INT AUTO_INCREMENT PRIMARY KEY,
        station_id BIGINT NOT NULL,
        lat DOUBLE, lon DOUBLE, capacity INT,
        num_bikes_available INT,
        num_mechanical INT, num_ebike INT, num_docks_available INT,
        fill_ratio FLOAT, imbalance FLOAT, h3_index VARCHAR(20),
        hour TINYINT, day_of_week TINYINT, is_weekend TINYINT,
        ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
    """
    cur = conn.cursor()
    cur.execute(ddl)
    conn.commit()
    cur.close()


COLUMNS = (
    "station_id, lat, lon, capacity, num_bikes_available, num_mechanical, "
    "num_ebike, num_docks_available, fill_ratio, imbalance, h3_index, "
    "hour, day_of_week, is_weekend"
)
INSERT_SQL = f"INSERT INTO {TABLE} ({COLUMNS}) VALUES ({', '.join(['%s'] * 14)})"


def _temporal_now() -> tuple[int, int, int]:
    now = datetime.now(timezone.utc)
    return now.hour, now.weekday(), int(now.weekday() >= 5)


# ---- version lente ----

def process_slow(stations: list[dict]) -> list[tuple]:
    hour, dow, wknd = _temporal_now()
    rows = []
    for s in stations:
        cap = s.get("capacity") or 0
        bikes = s.get("num_bikes_available") or 0
        fill = (bikes / cap) if cap > 0 else 0.0
        imbalance = abs(0.5 - fill)
        h3_index = h3.latlng_to_cell(s["lat"], s["lon"], H3_RESOLUTION)
        rows.append((
            s["station_id"], s["lat"], s["lon"], cap, bikes,
            s.get("num_mechanical", 0), s.get("num_ebike", 0),
            s.get("num_docks_available", 0),
            round(fill, 4), round(imbalance, 4), h3_index, hour, dow, wknd,
        ))
    return rows


def insert_slow(conn, rows: list[tuple]) -> None:
    # un execute + un commit par ligne : chaque commit paye un fsync InnoDB,
    # c'est ce qui rend cette version lente sur les gros batchs
    cur = conn.cursor()
    for r in rows:
        cur.execute(INSERT_SQL, r)
        conn.commit()
    cur.close()


# ---- version rapide ----

@njit(cache=True)
def _compute_metrics(bikes: np.ndarray, capacity: np.ndarray):
    n = bikes.shape[0]
    fill = np.empty(n, dtype=np.float64)
    imbalance = np.empty(n, dtype=np.float64)
    for i in range(n):
        cap = capacity[i]
        f = bikes[i] / cap if cap > 0 else 0.0
        fill[i] = f
        imbalance[i] = abs(0.5 - f)
    return fill, imbalance


# premier appel = compilation JIT ; on le fait au chargement du module pour
# ne pas fausser les mesures
_compute_metrics(np.ones(1, dtype=np.int64), np.ones(1, dtype=np.int64))


def process_fast(stations: list[dict]) -> list[tuple]:
    hour, dow, wknd = _temporal_now()

    bikes = np.array([s.get("num_bikes_available") or 0 for s in stations], dtype=np.int64)
    capacity = np.array([s.get("capacity") or 0 for s in stations], dtype=np.int64)

    fill, imbalance = _compute_metrics(bikes, capacity)
    fill = np.round(fill, 4)
    imbalance = np.round(imbalance, 4)

    # h3 n'a pas d'API vectorisée, on reste sur une comprehension
    h3_idx = [h3.latlng_to_cell(s["lat"], s["lon"], H3_RESOLUTION) for s in stations]

    return [
        (
            s["station_id"], s["lat"], s["lon"], int(capacity[i]), int(bikes[i]),
            s.get("num_mechanical", 0), s.get("num_ebike", 0),
            s.get("num_docks_available", 0),
            float(fill[i]), float(imbalance[i]), h3_idx[i], hour, dow, wknd,
        )
        for i, s in enumerate(stations)
    ]


def insert_fast(conn, rows: list[tuple]) -> None:
    # un seul INSERT ... VALUES (...),(...),... dans une seule transaction.
    # note : executemany de mysql-connector ne regroupe pas vraiment les
    # lignes sur des petits batchs (testé), d'où la requête construite à la main
    if not rows:
        return
    placeholders = ", ".join([f"({', '.join(['%s'] * 14)})"] * len(rows))
    sql = f"INSERT INTO {TABLE} ({COLUMNS}) VALUES {placeholders}"
    params = [v for row in rows for v in row]
    cur = conn.cursor()
    cur.execute(sql, params)
    conn.commit()
    cur.close()


def run_ingest(stations: list[dict], fast: bool) -> dict:
    """Ingestion complète d'un batch, avec le détail des temps process/insert."""
    conn = config.mysql_connection()
    try:
        ensure_table(conn)

        t0 = time.perf_counter()
        rows = process_fast(stations) if fast else process_slow(stations)
        t1 = time.perf_counter()
        (insert_fast if fast else insert_slow)(conn, rows)
        t2 = time.perf_counter()
    finally:
        conn.close()

    return {
        "mode": "fast" if fast else "slow",
        "count": len(stations),
        "process_ms": round((t1 - t0) * 1000, 3),
        "insert_ms": round((t2 - t1) * 1000, 3),
        "total_ms": round((t2 - t0) * 1000, 3),
    }
