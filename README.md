# VélibLake

Projet final du cours Data Lakes & Data Integration (EFREI 2025-2026).

Un data lake autour de la disponibilité des Vélib à Paris : on ingère l'état
temps réel du réseau via l'API GBFS, on l'historise en trois zones
(raw / staging / curated), un modèle XGBoost estime la demande et on expose le
tout via une API FastAPI. L'orchestration est faite avec Airflow.

Les détails et la justification des choix sont dans [DOCUMENTATION.md](DOCUMENTATION.md).

## Architecture

```
API Vélib GBFS ──> raw (S3/LocalStack) ──> staging (MySQL) ──> curated (Elasticsearch)
                    snapshots JSON          features + H3        état + prédictions
dataset UCI ──> modèle XGBoost ──────────────────────────────────────┘
```

## Prérequis

- Docker Desktop
- Python 3.10+ et uv (`pip install uv`)

## Installation

```bash
uv venv
source .venv/bin/activate        # Windows : .venv\Scripts\activate
uv pip install -e .

cp .env.example .env

# data stores (localstack, mysql, elasticsearch)
docker compose up -d
```

Attention sous Windows : activer le venv avant `uv pip install`, sinon uv
installe dans le python global. MySQL est exposé sur le port 3307 (3306 était
déjà pris chez moi par un MySQL local).

Le dataset historique (2e source, sert à entraîner le modèle) :

```bash
curl -L -o data/historical/bike_sharing.zip \
  "https://archive.ics.uci.edu/static/public/275/bike+sharing+dataset.zip"
# dézipper hour.csv dans data/historical/
```

## Lancer le pipeline à la main

```bash
python -m veliblake.ingest_velib             # API -> S3 (raw)
python -m veliblake.transform_to_staging     # S3 -> MySQL
python -m veliblake.train_model              # entraîne le modèle (une fois)
python -m veliblake.transform_to_curated     # MySQL -> Elasticsearch
```

## API

```bash
uvicorn veliblake.api:app --reload
# swagger : http://localhost:8000/docs
```

Endpoints :

- `GET /health` : état de l'API et des connexions (S3, MySQL, ES)
- `GET /raw?limit=` : liste des snapshots bruts en S3
- `GET /staging?limit=&station_id=` : lignes de la zone staging
- `GET /curated?limit=` : documents enrichis (ES)
- `GET /stats` : remplissage des trois zones
- `GET /nearby?lat=&lon=&radius_m=&only_available=` : stations proches, triées par distance
- `GET /predict?hour=&station_id=` : demande attendue + risque de pénurie d'une station
- `POST /ingest` et `POST /ingest_fast` : ingestion d'un batch JSON (niveau avancé, voir plus bas)

## Airflow

Le DAG `veliblake_pipeline` enchaîne extract -> raw -> staging -> curated toutes
les 10 minutes.

```bash
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
# UI : http://localhost:8080 (airflow / airflow)
```

## Niveau avancé : /ingest vs /ingest_fast

Les deux endpoints font la même chose (ingestion d'un batch de stations vers
MySQL) mais `/ingest` est volontairement naïf (boucle python, un commit par
ligne) alors que `/ingest_fast` vectorise les calculs (NumPy + Numba) et insère
tout en une seule transaction multi-lignes.

```bash
# avec l'API lancée :
python scripts/benchmark_ingest.py --runs 21
```

Résultats chez moi (médiane sur 21 runs) :

| batch | /ingest | /ingest_fast | gain |
|------:|--------:|-------------:|-----:|
| 1     | 3.6 ms  | 3.1 ms       | 12 % |
| 100   | 306.8 ms| 51.4 ms      | 83 % |

Exemple de payload :

```json
{ "data": { "stations": [
  { "station_id": 213688169, "lat": 48.86, "lon": 2.35, "capacity": 30,
    "num_bikes_available": 12, "num_mechanical": 8, "num_ebike": 4,
    "num_docks_available": 18 }
] } }
```
