"""Entraînement du modèle de prédiction de demande (XGBoost).

Source : dataset historique UCI Bike Sharing (data/historical/hour.csv) — la 2e
source du projet (dataset fichier). Le modèle prédit le nombre de vélos utilisés
`cnt` en fonction du contexte temporel + météo. Ce signal de demande sert ensuite
à enrichir la zone curated (flag des stations "à risque" de saturation).

Split temporel honnête : entraînement sur 2011, test sur 2012 (pas de fuite).

Usage :
    python -m veliblake.train_model
"""

from __future__ import annotations

import json

import pandas as pd
import xgboost as xgb
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

from . import config

FEATURES = [
    "season", "yr", "mnth", "hr", "holiday", "weekday",
    "workingday", "weathersit", "temp", "atemp", "hum", "windspeed",
]
TARGET = "cnt"


def load_data() -> pd.DataFrame:
    path = config.HISTORICAL_DIR / "hour.csv"
    if not path.exists():
        raise FileNotFoundError(
            f"{path} introuvable. Télécharge d'abord le dataset UCI Bike Sharing "
            "(voir README)."
        )
    return pd.read_csv(path)


def train() -> dict:
    df = load_data()

    # Split temporel : 2011 (yr=0) -> train, 2012 (yr=1) -> test.
    train_df = df[df["yr"] == 0]
    test_df = df[df["yr"] == 1]

    X_train, y_train = train_df[FEATURES], train_df[TARGET]
    X_test, y_test = test_df[FEATURES], test_df[TARGET]

    model = xgb.XGBRegressor(
        n_estimators=400,
        max_depth=6,
        learning_rate=0.05,
        subsample=0.9,
        colsample_bytree=0.9,
        random_state=42,
        n_jobs=-1,
    )
    model.fit(X_train, y_train)

    preds = model.predict(X_test)
    metrics = {
        "rmse": float(mean_squared_error(y_test, preds) ** 0.5),
        "mae": float(mean_absolute_error(y_test, preds)),
        "r2": float(r2_score(y_test, preds)),
        "n_train": int(len(X_train)),
        "n_test": int(len(X_test)),
    }

    # Valeurs météo "typiques" (médianes) : servent de défaut à la prédiction en
    # temps réel, car l'API Vélib ne fournit pas la météo. La demande est de toute
    # façon surtout pilotée par l'heure et le type de jour (cf. importances).
    weather_defaults = {
        c: float(df[c].median()) for c in ["temp", "atemp", "hum", "windspeed"]
    }

    # Sauvegarde du modèle + métadonnées.
    config.MODEL_DIR.mkdir(parents=True, exist_ok=True)
    model.save_model(config.MODEL_DIR / "demand_model.json")
    (config.MODEL_DIR / "model_meta.json").write_text(
        json.dumps(
            {
                "features": FEATURES,
                "target": TARGET,
                "metrics": metrics,
                "weather_defaults": weather_defaults,
                "cnt_max": int(df[TARGET].max()),
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    print(f"[model] entraîné sur {metrics['n_train']} h (2011), testé sur {metrics['n_test']} h (2012)")
    print(f"[model] RMSE={metrics['rmse']:.1f}  MAE={metrics['mae']:.1f}  R2={metrics['r2']:.3f}")

    # Importance des features (top 5), utile pour le rapport.
    importances = sorted(
        zip(FEATURES, model.feature_importances_), key=lambda x: x[1], reverse=True
    )[:5]
    print("[model] top features :", ", ".join(f"{f}({i:.2f})" for f, i in importances))
    print(f"[model] sauvegardé -> {config.MODEL_DIR / 'demand_model.json'}")

    return metrics


if __name__ == "__main__":
    train()
