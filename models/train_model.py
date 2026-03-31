"""
models/train_model.py
Trains two Random Forest classifiers:
  1. delay_model.pkl  - binary: will this flight be delayed?
  2. cause_model.pkl  - multi-class: what is the primary delay cause?

Run once before starting the pipeline.
"""
import os
import joblib
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report, accuracy_score

DATA_PATH = os.path.join(os.path.dirname(__file__), "..", "data", "Airline_Delay_Cause.csv")
MODEL_DIR = os.path.dirname(__file__)

FEATURES = ["month", "arr_flights", "arr_cancelled", "arr_diverted", "cancel_rate", "divert_rate"]

CAUSE_COLS = {
    "carrier":       "carrier_ct",
    "weather":       "weather_ct",
    "nas":           "nas_ct",
    "security":      "security_ct",
    "late_aircraft": "late_aircraft_ct",
}

def load_and_prepare(path: str) -> pd.DataFrame:
    required = ["arr_flights", "arr_del15", "arr_cancelled", "arr_diverted",
                "month", "carrier_ct", "weather_ct", "nas_ct", "security_ct", "late_aircraft_ct"]
    df = pd.read_csv(path, usecols=lambda c: c in required + ["year", "carrier", "airport"])
    df.dropna(subset=["arr_flights", "arr_del15", "arr_cancelled", "arr_diverted"], inplace=True)
    df["arr_flights"] = df["arr_flights"].clip(lower=1)

    # Derived features
    df["cancel_rate"] = df["arr_cancelled"] / df["arr_flights"]
    df["divert_rate"]  = df["arr_diverted"]  / df["arr_flights"]

    # Delay label: 25 % threshold matches US DOT statistics (~20-25 %)
    df["delay_ratio"]   = df["arr_del15"] / df["arr_flights"]
    df["label_delayed"] = (df["delay_ratio"] >= 0.25).astype(int)

    # Cause label: whichever cause count is highest
    cause_df = df[[v for v in CAUSE_COLS.values()]].copy()
    cause_df.columns = list(CAUSE_COLS.keys())
    df["delay_cause"] = cause_df.idxmax(axis=1)

    return df

def train_delay_model(df: pd.DataFrame):
    print("\n--- Training Delay Model (binary) ---")
    X = df[FEATURES]
    y = df["label_delayed"]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )

    clf = RandomForestClassifier(
        n_estimators=300, max_depth=15,
        random_state=42, n_jobs=-1
    )
    clf.fit(X_train, y_train)

    y_pred = clf.predict(X_test)
    print(f"Accuracy: {accuracy_score(y_test, y_pred):.4f}")
    print(classification_report(y_test, y_pred, target_names=["on-time", "delayed"]))

    out = os.path.join(MODEL_DIR, "delay_model.pkl")
    joblib.dump(clf, out)
    print(f"Saved -> {out}")
    return clf

def train_cause_model(df: pd.DataFrame):
    print("\n--- Training Cause Model (multi-class) ---")
    X = df[FEATURES]
    y = df["delay_cause"]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )

    clf = RandomForestClassifier(
        n_estimators=300, max_depth=15,
        random_state=42, n_jobs=-1
    )
    clf.fit(X_train, y_train)

    y_pred = clf.predict(X_test)
    print(f"Accuracy: {accuracy_score(y_test, y_pred):.4f}")
    print(classification_report(y_test, y_pred))

    out = os.path.join(MODEL_DIR, "cause_model.pkl")
    joblib.dump(clf, out)
    print(f"Saved -> {out}")
    return clf

if __name__ == "__main__":
    print(f"Loading dataset from: {DATA_PATH}")
    df = load_and_prepare(DATA_PATH)
    print(f"Dataset shape: {df.shape}")
    print(f"Delay distribution:\n{df['label_delayed'].value_counts(normalize=True).round(3)}")

    train_delay_model(df)
    train_cause_model(df)
    print("\nAll models trained successfully.")
