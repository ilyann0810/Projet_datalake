"""API gateway du data lake.

Expose les trois zones (raw/staging/curated) + health/stats, ainsi que les
endpoints d'ingestion du niveau avancé.

    uvicorn veliblake.api:app --reload
"""

from __future__ import annotations

from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

from . import config, ingest_service, predict
from .transform_to_curated import INDEX as CURATED_INDEX

app = FastAPI(
    title="VélibLake API",
    description="Data lake de prédiction de disponibilité Vélib' Paris",
    version="0.1.0",
)


@app.get("/health")
def health() -> dict:
    """Teste réellement chaque connexion et renvoie un statut par service."""
    connections = {}

    try:
        config.s3_client().list_buckets()
        connections["s3"] = "ok"
    except Exception as exc:
        connections["s3"] = f"error: {exc}"

    try:
        conn = config.mysql_connection()
        conn.ping(reconnect=False)
        conn.close()
        connections["mysql"] = "ok"
    except Exception as exc:
        connections["mysql"] = f"error: {exc}"

    try:
        connections["elasticsearch"] = "ok" if config.es_client().ping() else "unreachable"
    except Exception as exc:
        connections["elasticsearch"] = f"error: {exc}"

    all_ok = all(v == "ok" for v in connections.values())
    return {
        "status": "healthy" if all_ok else "degraded",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "connections": connections,
    }


@app.get("/raw")
def raw(limit: int = Query(10, ge=1, le=100)) -> dict:
    """Liste les snapshots présents dans le bucket S3, du plus récent au plus ancien."""
    try:
        s3 = config.s3_client()
        resp = s3.list_objects_v2(Bucket=config.S3_RAW_BUCKET, Prefix="velib/status/")
        objects = sorted(
            resp.get("Contents", []), key=lambda o: o["LastModified"], reverse=True
        )[:limit]
        return {
            "bucket": config.S3_RAW_BUCKET,
            "count": len(objects),
            "snapshots": [
                {
                    "key": o["Key"],
                    "size_bytes": o["Size"],
                    "last_modified": o["LastModified"].isoformat(),
                }
                for o in objects
            ],
        }
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"S3 indisponible : {exc}")


@app.get("/staging")
def staging(
    limit: int = Query(20, ge=1, le=500),
    station_id: int | None = None,
) -> dict:
    """Lignes de la zone staging. Sans filtre, renvoie le dernier snapshot."""
    try:
        conn = config.mysql_connection()
        cur = conn.cursor(dictionary=True)
        if station_id is not None:
            cur.execute(
                "SELECT * FROM station_status WHERE station_id = %s "
                "ORDER BY snapshot_ts DESC LIMIT %s",
                (station_id, limit),
            )
        else:
            cur.execute(
                "SELECT * FROM station_status "
                "WHERE snapshot_ts = (SELECT MAX(snapshot_ts) FROM station_status) "
                "LIMIT %s",
                (limit,),
            )
        rows = cur.fetchall()
        cur.close()
        conn.close()
        return {"count": len(rows), "rows": rows}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"MySQL indisponible : {exc}")


@app.get("/curated")
def curated(limit: int = Query(20, ge=1, le=500)) -> dict:
    """Documents de la zone curated (état des stations + champs du modèle)."""
    try:
        es = config.es_client()
        resp = es.search(index=CURATED_INDEX, size=limit, query={"match_all": {}})
        hits = [h["_source"] for h in resp["hits"]["hits"]]
        return {"count": len(hits), "stations": hits}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Elasticsearch indisponible : {exc}")


@app.get("/stats")
def stats() -> dict:
    """Remplissage des trois zones. Chaque zone est interrogée indépendamment,
    une zone en panne n'empêche pas de voir les autres."""
    result: dict = {"timestamp": datetime.now(timezone.utc).isoformat()}

    try:
        s3 = config.s3_client()
        resp = s3.list_objects_v2(Bucket=config.S3_RAW_BUCKET, Prefix="velib/status/")
        contents = resp.get("Contents", [])
        result["raw"] = {
            "snapshots": len(contents),
            "total_bytes": sum(o["Size"] for o in contents),
        }
    except Exception as exc:
        result["raw"] = {"error": str(exc)}

    try:
        conn = config.mysql_connection()
        cur = conn.cursor()
        cur.execute(
            "SELECT COUNT(*), COUNT(DISTINCT station_id), COUNT(DISTINCT snapshot_ts) "
            "FROM station_status"
        )
        n_rows, n_stations, n_snaps = cur.fetchone()
        cur.close()
        conn.close()
        result["staging"] = {
            "rows": n_rows,
            "distinct_stations": n_stations,
            "distinct_snapshots": n_snaps,
        }
    except Exception as exc:
        result["staging"] = {"error": str(exc)}

    try:
        es = config.es_client()
        result["curated"] = {"documents": es.count(index=CURATED_INDEX)["count"]}
    except Exception as exc:
        result["curated"] = {"error": str(exc)}

    return result


@app.get("/nearby")
def nearby(
    lat: float = Query(..., description="Latitude"),
    lon: float = Query(..., description="Longitude"),
    radius_m: int = Query(500, ge=50, le=5000),
    only_available: bool = Query(False, description="Uniquement les stations avec vélos"),
    limit: int = Query(10, ge=1, le=50),
) -> dict:
    """Stations autour d'un point, triées par distance (geo_distance ES)."""
    try:
        es = config.es_client()
        filters: list[dict] = [
            {"geo_distance": {"distance": f"{radius_m}m", "location": {"lat": lat, "lon": lon}}}
        ]
        if only_available:
            filters.append({"range": {"num_bikes_available": {"gt": 0}}})

        resp = es.search(
            index=CURATED_INDEX,
            size=limit,
            query={"bool": {"filter": filters}},
            sort=[{"_geo_distance": {"location": {"lat": lat, "lon": lon}, "order": "asc", "unit": "m"}}],
            source=["name", "num_bikes_available", "num_ebike", "num_docks_available",
                    "fill_ratio", "depletion_risk", "location"],
        )
        stations = []
        for h in resp["hits"]["hits"]:
            s = h["_source"]
            s["distance_m"] = round(h["sort"][0], 1)
            stations.append(s)
        return {"count": len(stations), "stations": stations}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Elasticsearch indisponible : {exc}")


@app.get("/predict")
def predict_endpoint(
    station_id: int | None = None,
    hour: int | None = Query(None, ge=0, le=23),
) -> dict:
    """Demande réseau attendue pour l'heure donnée (défaut : maintenant),
    et risque de pénurie d'une station si station_id est fourni."""
    now = datetime.now(timezone.utc)
    dt = now.replace(hour=hour) if hour is not None else now

    try:
        demand, demand_norm = predict.demand_context(dt)
    except FileNotFoundError:
        raise HTTPException(status_code=503, detail="Modèle non entraîné (lance train_model).")

    result = {
        "context": {"hour": dt.hour, "weekday": dt.weekday()},
        "expected_demand": round(demand, 1),
        "demand_norm": round(demand_norm, 3),
    }

    if station_id is not None:
        try:
            es = config.es_client()
            doc = es.get(index=CURATED_INDEX, id=station_id)["_source"]
        except Exception:
            raise HTTPException(status_code=404, detail=f"Station {station_id} introuvable en curated.")
        result["station"] = {
            "station_id": station_id,
            "name": doc.get("name"),
            "num_bikes_available": doc.get("num_bikes_available"),
            "fill_ratio": doc.get("fill_ratio"),
            "depletion_risk": predict.depletion_risk(doc.get("fill_ratio"), demand_norm),
        }
    return result


class StationIn(BaseModel):
    station_id: int
    lat: float
    lon: float
    capacity: int = 0
    num_bikes_available: int = 0
    num_mechanical: int = 0
    num_ebike: int = 0
    num_docks_available: int = 0


class IngestData(BaseModel):
    stations: list[StationIn]


class IngestPayload(BaseModel):
    data: IngestData


@app.post("/ingest")
def ingest(payload: IngestPayload) -> dict:
    """Ingestion d'un batch de stations, version de référence (chronométrée)."""
    stations = [s.model_dump() for s in payload.data.stations]
    try:
        return ingest_service.run_ingest(stations, fast=False)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Ingestion échouée : {exc}")


@app.post("/ingest_fast")
def ingest_fast(payload: IngestPayload) -> dict:
    """Même ingestion, version optimisée (numpy/numba + insert multi-lignes)."""
    stations = [s.model_dump() for s in payload.data.stations]
    try:
        return ingest_service.run_ingest(stations, fast=True)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Ingestion échouée : {exc}")
