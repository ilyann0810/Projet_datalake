"""DAG Airflow — pipeline VélibLake de bout en bout.

Orchestre, à intervalle régulier, la chaîne :
    extract (API GBFS) -> raw (S3) -> staging (MySQL) -> curated (Elasticsearch)

Chaque tâche réutilise les fonctions du package `veliblake` (monté dans
/opt/airflow/project, ajouté au PYTHONPATH par docker-compose.airflow.yml).
Le modèle XGBoost est supposé déjà entraîné (artefact dans models/) ; il est
chargé par l'étape curated pour calculer le risque de pénurie.
"""

from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "veliblake",
    "depends_on_past": False,
    "retries": 1,
}


def _extract_to_raw(**_):
    from veliblake.ingest_velib import ingest

    return ingest()


def _raw_to_staging(**_):
    from veliblake.transform_to_staging import transform_to_staging

    return transform_to_staging()


def _staging_to_curated(**_):
    from veliblake.transform_to_curated import transform_to_curated

    return transform_to_curated()


with DAG(
    dag_id="veliblake_pipeline",
    description="API Vélib -> raw -> staging -> curated",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="*/10 * * * *",  # toutes les 10 minutes
    catchup=False,
    max_active_runs=1,
    tags=["veliblake", "datalake"],
) as dag:

    extract = PythonOperator(task_id="extract_to_raw", python_callable=_extract_to_raw)
    staging = PythonOperator(task_id="raw_to_staging", python_callable=_raw_to_staging)
    curated = PythonOperator(task_id="staging_to_curated", python_callable=_staging_to_curated)

    extract >> staging >> curated
