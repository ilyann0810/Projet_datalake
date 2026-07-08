"""Configuration centralisée, lue depuis l'environnement (.env) avec des défauts locaux.

Toutes les connexions (API, S3, MySQL, Elasticsearch) passent par ici pour éviter
d'éparpiller des URLs/identifiants en dur dans le code.
"""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

# Charge .env s'il existe (sinon on garde les valeurs par défaut ci-dessous).
load_dotenv()

# Racine du projet (…/projet datalake), utile pour les chemins de data locaux.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
HISTORICAL_DIR = DATA_DIR / "historical"
MODEL_DIR = PROJECT_ROOT / "models"


def _get(name: str, default: str) -> str:
    return os.environ.get(name, default)


# --- API Vélib GBFS ---
GBFS_BASE_URL = _get(
    "GBFS_BASE_URL",
    "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole",
)

# --- S3 (LocalStack) : zone raw ---
S3_ENDPOINT_URL = _get("S3_ENDPOINT_URL", "http://localhost:4566")
AWS_ACCESS_KEY_ID = _get("AWS_ACCESS_KEY_ID", "test")
AWS_SECRET_ACCESS_KEY = _get("AWS_SECRET_ACCESS_KEY", "test")
AWS_DEFAULT_REGION = _get("AWS_DEFAULT_REGION", "eu-west-3")
S3_RAW_BUCKET = _get("S3_RAW_BUCKET", "raw")

# --- MySQL : zone staging ---
MYSQL_HOST = _get("MYSQL_HOST", "localhost")
MYSQL_PORT = int(_get("MYSQL_PORT", "3307"))
MYSQL_USER = _get("MYSQL_USER", "root")
MYSQL_PASSWORD = _get("MYSQL_PASSWORD", "root")
MYSQL_DATABASE = _get("MYSQL_DATABASE", "staging")

# --- Elasticsearch : zone curated ---
ES_URL = _get("ES_URL", "http://localhost:9200")
ES_CURATED_INDEX = _get("ES_CURATED_INDEX", "curated_stations")


def s3_client():
    """Retourne un client boto3 S3 configuré pour LocalStack."""
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=AWS_DEFAULT_REGION,
    )


def mysql_connection(database: str | None = None):
    """Retourne une connexion MySQL. Par défaut sur la base staging."""
    import mysql.connector

    return mysql.connector.connect(
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=database if database is not None else MYSQL_DATABASE,
    )


def es_client():
    """Retourne un client Elasticsearch."""
    from elasticsearch import Elasticsearch

    return Elasticsearch(ES_URL)
