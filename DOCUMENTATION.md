# VélibLake : rapport technique

Ilyann Mouisset--Ferrara, Data Lakes & Data Integration, EFREI 2025-2026
Dépôt : https://github.com/ilyann0810/Projet_datalake

## Le projet

L'idée de départ : quand on prend un Vélib tous les jours, la vraie question
c'est "est-ce qu'il restera un vélo à ma station dans une demi-heure ?". J'ai
donc construit un data lake qui ingère en continu l'état du réseau Vélib,
l'historise, et croise cet état avec un modèle de demande pour estimer un
risque de pénurie par station. Le tout est exposé par une API.

J'ai choisi ce sujet plutôt qu'un dataset NLP ou images classique parce que les
données de mobilité ont une vraie dimension temps réel (ce qui justifie
l'orchestration schedulée) et une dimension géospatiale qui m'a permis
d'exploiter Elasticsearch au-delà de la recherche de texte.

## Les deux sources de données

Le sujet demande une source API et une source fichier.

**API : Vélib GBFS.** L'open data Vélib expose deux flux JSON publics (pas de
clé nécessaire) : `station_status` (vélos mécaniques/électriques et bornes
libres par station, mis à jour en continu) et `station_information` (nom,
position, capacité). C'est cette source qui alimente le lake à intervalle
régulier via Airflow.

**Fichier : UCI Bike Sharing.** Prédire la disponibilité demande un historique,
or l'API ne donne qu'un instantané et je ne pouvais pas attendre des semaines
de collecte. Le dataset UCI Bike Sharing contient 17 379 relevés horaires
d'usage d'un système de vélos en libre service sur deux ans (comptages + météo
+ calendrier). Il se télécharge par une simple URL, sans compte, ce qui rend le
projet reproductible facilement. Il sert à entraîner le modèle de demande. En
production on utiliserait plutôt l'historique Vélib que le DAG accumule tout
seul au fil des runs (j'en reparle dans les limites).

## Architecture du lake

J'ai gardé la structure raw / staging / curated vue en cours.

**raw = S3 (LocalStack).** Contrainte du sujet (S3 ou Elasticsearch). Les
snapshots JSON sont stockés bruts, tels que reçus de l'API, avec une clé
partitionnée par date (`velib/status/2026/07/07/snapshot_<ts>.json`). Si une
transformation est buggée, on peut toujours rejouer depuis le raw.

**staging = MySQL.** Une fois le snapshot aplati (jointure status × information
sur `station_id`), les données sont tabulaires : un SGBD relationnel apporte le
schéma, le typage et la possibilité de valider en SQL. Chaque ligne =
(station, snapshot) avec les features calculées :

- `fill_ratio` : vélos / capacité. Il dépasse parfois 1 (jusqu'à 1.8 observé),
  et ce n'est pas un bug : Vélib accepte des vélos au-delà des bornes et la
  capacité déclarée n'est pas toujours à jour. Je l'ai gardé tel quel plutôt
  que de le tronquer.
- `h3_index` : cellule H3 (résolution 9, hexagones d'environ 170 m), pour
  pouvoir agréger spatialement.
- `hour`, `day_of_week`, `is_weekend` : le contexte temporel pour le modèle.

L'insertion est faite en batch avec une contrainte
`UNIQUE (station_id, snapshot_ts)` + `INSERT IGNORE`, donc rejouer une
transformation ne duplique rien.

**curated = Elasticsearch.** Le choix le moins évident. Je voulais un endpoint
"stations autour de moi" et ES gère nativement les requêtes `geo_distance` sur
un champ `geo_point`, avec tri par distance, là où la même chose en MySQL
demande des formules de haversine à la main. Chaque station est un document
(`_id` = station_id, donc l'état courant est upserté à chaque run) contenant
l'état + les champs calculés par le modèle.

## Le modèle

C'est un XGBoost de régression entraîné sur le dataset UCI : il prédit la
demande horaire de vélos (`cnt`) à partir de l'heure, du type de jour et de la
météo. Point important : le split est temporel (train = 2011, test = 2012),
pas aléatoire. Sur des séries temporelles, un split aléatoire fait fuiter le
futur dans le train et donne des scores flatteurs mais faux.

Résultats sur le test 2012 : RMSE 124.8, MAE 89.7, R² 0.643. Le R² est
plafonné par la forte croissance du trafic entre 2011 et 2012 (le modèle ne
peut pas la deviner). Les features les plus importantes sont l'heure (0.29) et
le fait que ce soit un jour travaillé (0.26) : on retrouve les pics
domicile-travail, ce qui est rassurant.

Côté Vélib, le modèle donne une demande réseau attendue pour l'heure courante
(normalisée entre 0 et 1), et je la croise avec le remplissage de chaque
station : `depletion_risk = demande_normalisée × (1 - fill_ratio)`. Une station
presque vide à 8h un mardi ressort avec un risque élevé ; la même station à 3h
du matin, non. Ce champ est indexé dans ES, donc on peut chercher "les stations
à risque à moins de 500 m de moi" en une requête.

## Orchestration Airflow

Le DAG `veliblake_pipeline` enchaîne trois PythonOperator :
`extract_to_raw` -> `raw_to_staging` -> `staging_to_curated`, schedulé toutes les
10 minutes (`catchup=False`, `max_active_runs=1`). Chaque tâche appelle
directement les fonctions du package `veliblake`, monté dans les conteneurs et
ajouté au PYTHONPATH, donc pas de code dupliqué entre le DAG et les scripts.

Le déploiement Airflow (LocalExecutor + Postgres) est dans un compose séparé
qui rejoint le réseau du compose principal : les tâches parlent aux services
par leur nom (`localstack`, `mysql`, `elasticsearch`) au lieu de localhost.
L'image est buildée depuis `Dockerfile.airflow` (Airflow officiel + les
dépendances du pipeline).

## L'API

FastAPI, lancée avec uvicorn. Les cinq endpoints demandés sont là :

- `/health` vérifie réellement chaque connexion (un `list_buckets` sur S3, un
  ping MySQL, un ping ES) et renvoie un statut par service ;
- `/raw`, `/staging`, `/curated` exposent chaque zone avec un paramètre
  `limit` (et un filtre `station_id` pour staging) ;
- `/stats` compte ce que contient chaque zone (snapshots et octets en S3,
  lignes/stations/snapshots en MySQL, documents en ES).

Et deux endpoints métier en plus : `/nearby` (recherche géo triée par distance,
avec option "seulement les stations où il reste des vélos") et `/predict`
(demande attendue à une heure donnée, plus le risque d'une station précise).

Chaque endpoint attrape les erreurs de connexion et renvoie un 503 avec un
message exploitable plutôt qu'une stacktrace ; les paramètres sont validés par
FastAPI/Pydantic (bornes sur limit, radius, hour...).

## Niveau avancé : /ingest et /ingest_fast

Les deux endpoints POST acceptent le même payload JSON (un batch de stations)
et produisent exactement les mêmes lignes en base. Seule l'implémentation
change, pour que la comparaison soit honnête.

`/ingest` est la version qu'on écrit spontanément : une boucle python qui
calcule les features station par station, puis un `execute` + `commit` par
ligne. C'est ce commit par ligne qui coûte cher : chaque commit force un fsync
du journal InnoDB.

`/ingest_fast` optimise les deux étages :

1. les métriques numériques (fill_ratio, déséquilibre) sont calculées sur des
   tableaux NumPy par un noyau compilé avec Numba (`@njit`). La compilation JIT
   a lieu au chargement du module (warm-up), pas pendant la mesure ;
2. l'insertion est un seul `INSERT ... VALUES (...),(...),...` multi-lignes
   dans une seule transaction (un aller-retour au lieu de N) ;
3. le chargement du modèle et le contexte de demande sont mis en cache
   (`lru_cache`).

Benchmark (médiane sur 21 runs, script `scripts/benchmark_ingest.py`, mesure
côté serveur pour exclure la latence HTTP) :

| batch | /ingest | /ingest_fast | speedup | gain |
|------:|--------:|-------------:|--------:|-----:|
| 1     | 3.56 ms | 3.13 ms      | 1.14×   | 12 % |
| 100   | 306.8 ms| 51.4 ms      | 5.97×   | 83 % |

Le batch de 100 dépasse largement les 30 % demandés. Sur un batch de 1 le gain
est marginal, ce qui est logique : il n'y a rien à batcher et l'overhead fixe
domine. Au passage, j'ai d'abord essayé `executemany` de mysql-connector en
pensant qu'il regroupait les lignes : en réalité sur des petits batchs il
n'apporte quasiment rien, d'où le multi-row INSERT construit explicitement.

## Installation

Voir le README pour le pas-à-pas complet. En résumé : `uv venv` +
`uv pip install -e .`, `docker compose up -d` pour les data stores, le compose
Airflow en plus si on veut l'orchestration, télécharger `hour.csv` (UCI) dans
`data/historical/`, puis lancer les quatre modules dans l'ordre (ou laisser le
DAG tourner). L'API se lance avec uvicorn et se teste sur `/docs`.

Deux pièges rencontrés sous Windows, documentés dans le README : uv installe
dans le python global si le venv n'est pas activé, et j'ai mappé MySQL sur
3307 parce que 3306 était pris par une installation locale.

## Limites et suites possibles

- Le modèle est entraîné sur un historique d'usage générique, pas sur Vélib
  même : le transfert est raisonnable (mêmes dynamiques horaires) mais pas
  parfait. Le DAG accumule justement l'historique Vélib à chaque run ; avec
  quelques semaines de collecte on pourrait entraîner un modèle par station,
  voire un modèle séquentiel (LSTM) sur les séries de chaque station.
- LocalStack en édition community ne persiste pas les buckets S3 entre deux
  redémarrages de Docker : il faut relancer une ingestion. Les volumes MySQL
  et ES persistent, eux.
- La météo temps réel n'est pas branchée (le modèle utilise des valeurs
  médianes par défaut) ; l'API open-meteo serait le candidat naturel.
- Une détection d'anomalies (stations bloquées, capteurs HS) par Isolation
  Forest sur les séries de remplissage serait une extension naturelle de la
  zone curated.
