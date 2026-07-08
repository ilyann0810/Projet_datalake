"""Benchmark /ingest vs /ingest_fast (niveau avancé).

Construit des batches de 1 et 100 stations (récupérées via /staging), appelle
chaque endpoint plusieurs fois, et rapporte les temps moyens + le speedup.

Prérequis : l'API doit tourner (uvicorn veliblake.api:app).

Usage :
    python scripts/benchmark_ingest.py [--url http://127.0.0.1:8000] [--runs 15]
"""

from __future__ import annotations

import argparse
import statistics

import requests

FIELDS = [
    "station_id", "lat", "lon", "capacity",
    "num_bikes_available", "num_mechanical", "num_ebike", "num_docks_available",
]


def get_sample(base: str, n: int) -> list[dict]:
    """Récupère n stations réelles depuis /staging pour construire les payloads."""
    resp = requests.get(f"{base}/staging", params={"limit": n}, timeout=30)
    resp.raise_for_status()
    rows = resp.json()["rows"]
    return [{k: r[k] for k in FIELDS} for r in rows]


def bench_endpoint(base: str, endpoint: str, stations: list[dict], runs: int) -> float:
    """Appelle l'endpoint `runs` fois, renvoie le temps total_ms médian (mesuré côté serveur)."""
    payload = {"data": {"stations": stations}}
    times = []
    for _ in range(runs):
        resp = requests.post(f"{base}/{endpoint}", json=payload, timeout=60)
        resp.raise_for_status()
        times.append(resp.json()["total_ms"])
    return statistics.median(times)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--runs", type=int, default=15)
    args = parser.parse_args()

    print(f"Benchmark /ingest vs /ingest_fast ({args.runs} runs, médiane)\n")
    print(f"{'batch':>6} | {'/ingest (ms)':>13} | {'/ingest_fast (ms)':>18} | {'speedup':>8} | gain")
    print("-" * 66)

    for size in (1, 100):
        stations = get_sample(args.url, size)
        slow = bench_endpoint(args.url, "ingest", stations, args.runs)
        fast = bench_endpoint(args.url, "ingest_fast", stations, args.runs)
        speedup = slow / fast if fast else float("inf")
        gain = (1 - fast / slow) * 100 if slow else 0
        print(f"{size:>6} | {slow:>13.3f} | {fast:>18.3f} | {speedup:>7.2f}x | {gain:>5.1f}%")

    print("\nObjectif du sujet : /ingest_fast >= 30% plus rapide que /ingest sur le batch de 100.")


if __name__ == "__main__":
    main()
