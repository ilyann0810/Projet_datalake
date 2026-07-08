"""Prédiction : demande attendue + risque de pénurie par station.

Charge le modèle XGBoost entraîné et expose deux fonctions :
- expected_demand(...)  : demande réseau attendue pour un contexte temporel donné.
- depletion_risk(...)   : score 0-1 par station (réseau chargé + station presque vide).

Le modèle est chargé une seule fois (cache module) pour éviter de relire le
fichier à chaque appel — utile pour l'API et pour /ingest_fast.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from functools import lru_cache

import xgboost as xgb

from . import config

_SEASON_BY_MONTH = {  # approximations météo (hémisphère nord)
    12: 1, 1: 1, 2: 1, 3: 2, 4: 2, 5: 2,
    6: 3, 7: 3, 8: 3, 9: 4, 10: 4, 11: 4,
}


@lru_cache(maxsize=1)
def _load():
    """Charge le modèle + métadonnées (une seule fois)."""
    meta = json.loads((config.MODEL_DIR / "model_meta.json").read_text(encoding="utf-8"))
    model = xgb.XGBRegressor()
    model.load_model(config.MODEL_DIR / "demand_model.json")
    return model, meta


def _feature_row(dt: datetime, meta: dict) -> list[float]:
    """Construit la ligne de features attendue par le modèle pour un instant donné."""
    wd = meta["weather_defaults"]
    month = dt.month
    weekday = dt.weekday()  # lundi=0 (comme le dataset : 0=dim ? -> voir note)
    # Dataset UCI : weekday 0=dimanche..6=samedi. Python : 0=lundi..6=dimanche.
    # Conversion : dim=6->0, lun=0->1, ..., sam=5->6.
    uci_weekday = (weekday + 1) % 7
    workingday = int(weekday < 5)  # lun-ven
    return [
        _SEASON_BY_MONTH[month],  # season
        1,                        # yr (2012, le plus récent connu)
        month,                    # mnth
        dt.hour,                  # hr
        0,                        # holiday (inconnu en live -> 0)
        uci_weekday,              # weekday (convention UCI)
        workingday,               # workingday
        1,                        # weathersit (1 = beau, défaut)
        wd["temp"], wd["atemp"], wd["hum"], wd["windspeed"],
    ]


def expected_demand(dt: datetime | None = None) -> float:
    """Demande réseau attendue (nb de vélos utilisés) pour le contexte temporel."""
    model, meta = _load()
    dt = dt or datetime.now(timezone.utc)
    pred = float(model.predict([_feature_row(dt, meta)])[0])
    return max(pred, 0.0)


def depletion_risk(fill_ratio: float | None, demand_norm: float) -> float:
    """Risque de pénurie 0-1 : réseau chargé (demand_norm haut) ET station peu remplie.

    demand_norm : demande attendue normalisée dans [0,1].
    """
    if fill_ratio is None:
        return 0.0
    emptiness = max(0.0, 1.0 - fill_ratio)  # 0 = pleine, 1 = vide
    return round(demand_norm * emptiness, 4)


def demand_context(dt: datetime | None = None) -> tuple[float, float]:
    """Renvoie (demande attendue, demande normalisée [0,1]) pour l'instant courant."""
    _, meta = _load()
    demand = expected_demand(dt)
    demand_norm = min(demand / meta["cnt_max"], 1.0)
    return demand, demand_norm
