"""Ingestion : API Vélib GBFS -> zone raw (S3/LocalStack + copie locale).

Première étape du pipeline. Récupère l'état temps réel du réseau Vélib
(station_status + station_information), en fait un snapshot horodaté, et le
dépose tel quel (données brutes, non transformées) dans la zone raw.

Usage :
    python -m veliblake.ingest_velib                 # API -> local + S3
    python -m veliblake.ingest_velib --local-only    # API -> local seulement
"""

from __future__ import annotations

import argparse
import io
import json
import time
from datetime import datetime, timezone

import requests

from . import config


def fetch_feed(name: str, timeout: int = 30) -> dict:
    """Télécharge un flux GBFS (ex: 'station_status') et renvoie son JSON."""
    url = f"{config.GBFS_BASE_URL}/{name}.json"
    resp = requests.get(url, timeout=timeout)
    resp.raise_for_status()
    return resp.json()


def build_snapshot() -> dict:
    """Construit un snapshot brut combinant statut temps réel + infos stations."""
    status = fetch_feed("station_status")
    information = fetch_feed("station_information")
    return {
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "station_status": status,
        "station_information": information,
    }


def save_local(snapshot: dict, ts: int) -> str:
    """Sauvegarde une copie locale du snapshot dans data/raw/. Renvoie le chemin."""
    config.RAW_DIR.mkdir(parents=True, exist_ok=True)
    path = config.RAW_DIR / f"velib_snapshot_{ts}.json"
    path.write_text(json.dumps(snapshot, ensure_ascii=False), encoding="utf-8")
    return str(path)


def upload_s3(snapshot: dict, ts: int) -> str:
    """Téléverse le snapshot dans le bucket raw (LocalStack). Renvoie la clé S3."""
    s3 = config.s3_client()

    # Crée le bucket s'il n'existe pas encore (pratique au premier lancement).
    existing = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    if config.S3_RAW_BUCKET not in existing:
        s3.create_bucket(
            Bucket=config.S3_RAW_BUCKET,
            CreateBucketConfiguration={"LocationConstraint": config.AWS_DEFAULT_REGION},
        )

    day = datetime.now(timezone.utc).strftime("%Y/%m/%d")
    key = f"velib/status/{day}/snapshot_{ts}.json"
    body = io.BytesIO(json.dumps(snapshot, ensure_ascii=False).encode("utf-8"))
    s3.upload_fileobj(body, config.S3_RAW_BUCKET, key)
    return key


def summarize(snapshot: dict) -> str:
    """Petit résumé lisible pour vérifier que l'ingestion a du sens."""
    stations = snapshot["station_status"]["data"]["stations"]
    total_bikes = sum(s.get("num_bikes_available", 0) for s in stations)
    total_docks = sum(s.get("num_docks_available", 0) for s in stations)
    return (
        f"{len(stations)} stations | {total_bikes} vélos dispo | {total_docks} bornes libres"
    )


def ingest(local_only: bool = False) -> dict:
    """Exécute une ingestion complète. Renvoie un dict de métadonnées."""
    ts = int(time.time())
    snapshot = build_snapshot()

    local_path = save_local(snapshot, ts)
    print(f"[raw] copie locale : {local_path}")
    print(f"[raw] {summarize(snapshot)}")

    s3_key = None
    if not local_only:
        try:
            s3_key = upload_s3(snapshot, ts)
            print(f"[raw] S3 -> s3://{config.S3_RAW_BUCKET}/{s3_key}")
        except Exception as exc:  # LocalStack peut être éteint : on ne bloque pas
            print(f"[raw] AVERTISSEMENT : upload S3 échoué ({exc}). "
                  f"Lance 'docker compose up -d localstack' puis réessaie.")

    return {"timestamp": ts, "local_path": local_path, "s3_key": s3_key}


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingestion Vélib GBFS -> zone raw")
    parser.add_argument(
        "--local-only",
        action="store_true",
        help="N'écrit que la copie locale (pas d'upload S3).",
    )
    args = parser.parse_args()
    ingest(local_only=args.local_only)


if __name__ == "__main__":
    main()
