"""
producer/flight_producer.py
Reads Airline_Delay_Cause.csv, enriches records with simulated weather,
and publishes JSON messages to the 'flight_delays' Kafka topic continuously.
"""
import json
import os
import random
import time
from datetime import datetime

import numpy as np
import pandas as pd
from kafka import KafkaProducer

# ── Config ──────────────────────────────────────────────────────────────
KAFKA_BROKER   = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC    = os.getenv("KAFKA_TOPIC",  "flight_delays")
DATA_PATH      = os.path.join(os.path.dirname(__file__), "..", "data", "Airline_Delay_Cause.csv")
DELAY_RATIO_THRESHOLD = 0.25
SLEEP_MIN, SLEEP_MAX  = 0.3, 1.2

# ── Seasonal weather model ───────────────────────────────────────────────
MONTH_WEATHER = {
    1:  {"label": "winter",   "storm": 0.40, "fog": 0.35},
    2:  {"label": "winter",   "storm": 0.35, "fog": 0.30},
    3:  {"label": "spring",   "storm": 0.25, "fog": 0.20},
    4:  {"label": "spring",   "storm": 0.20, "fog": 0.15},
    5:  {"label": "spring",   "storm": 0.20, "fog": 0.10},
    6:  {"label": "summer",   "storm": 0.30, "fog": 0.05},
    7:  {"label": "summer",   "storm": 0.35, "fog": 0.05},
    8:  {"label": "summer",   "storm": 0.30, "fog": 0.08},
    9:  {"label": "fall",     "storm": 0.18, "fog": 0.12},
    10: {"label": "fall",     "storm": 0.15, "fog": 0.18},
    11: {"label": "fall",     "storm": 0.25, "fog": 0.28},
    12: {"label": "winter",   "storm": 0.42, "fog": 0.38},
}

def simulate_weather(month: int) -> dict:
    cfg = MONTH_WEATHER.get(month, {"label": "unknown", "storm": 0.20, "fog": 0.15})
    has_storm = random.random() < cfg["storm"]
    has_fog   = random.random() < cfg["fog"]
    wind      = round(random.uniform(5, 80) if has_storm else random.uniform(0, 30), 1)
    vis       = round(random.uniform(0.5, 5) if has_fog  else random.uniform(5, 20), 1)
    return {
        "weather_label": cfg["label"],
        "has_storm":     has_storm,
        "has_fog":       has_fog,
        "wind_speed_kmh": wind,
        "visibility_km":  vis,
    }

def load_dataset(path: str) -> pd.DataFrame:
    required = [
        "year", "month", "carrier", "airport",
        "arr_flights", "arr_del15", "arr_cancelled", "arr_diverted",
        "carrier_ct", "weather_ct", "nas_ct", "security_ct", "late_aircraft_ct",
    ]
    df = pd.read_csv(path, usecols=lambda c: c in required)
    df.dropna(subset=["arr_flights", "arr_del15", "arr_cancelled", "arr_diverted"], inplace=True)
    df["arr_flights"] = df["arr_flights"].clip(lower=1)
    return df

def build_message(row: pd.Series) -> dict:
    month = int(row.get("month", 6))
    arr_flights  = float(row["arr_flights"])
    arr_del15    = float(row.get("arr_del15",    0))
    arr_cancelled= float(row.get("arr_cancelled",0))
    arr_diverted = float(row.get("arr_diverted", 0))
    carrier_ct   = float(row.get("carrier_ct",   0))
    weather_ct   = float(row.get("weather_ct",   0))
    nas_ct       = float(row.get("nas_ct",       0))
    security_ct  = float(row.get("security_ct",  0))
    late_aircraft_ct = float(row.get("late_aircraft_ct", 0))

    delay_rate   = arr_del15    / arr_flights
    cancel_rate  = arr_cancelled/ arr_flights
    divert_rate  = arr_diverted / arr_flights
    weather_share= weather_ct   / arr_flights if arr_flights else 0
    carrier_share= carrier_ct   / arr_flights if arr_flights else 0
    nas_share    = nas_ct       / arr_flights if arr_flights else 0

    weather = simulate_weather(month)
    # Add randomness for demo
    random_delay = random.random()

    # Weather-based realistic delays (~10–15%)
    if weather["has_storm"] and random.random() < 0.5:
        label = 1
    elif weather["has_fog"] and random.random() < 0.3:
        label = 1
    elif random.random() < 0.08:
        label = 1
    else:
        label = 0


    return {
        "event_time":         datetime.utcnow().isoformat(),
        "year":               int(row.get("year", 2023)),
        "month":              month,
        "carrier":            str(row.get("carrier", "XX")),
        "airport":            str(row.get("airport", "XXX")),
        "arr_flights":        int(arr_flights),
        "arr_del15":          int(arr_del15),
        "arr_cancelled":      int(arr_cancelled),
        "arr_diverted":       int(arr_diverted),
        "carrier_ct":         int(carrier_ct),
        "weather_ct":         int(weather_ct),
        "nas_ct":             int(nas_ct),
        "security_ct":        int(security_ct),
        "late_aircraft_ct":   int(late_aircraft_ct),
        "delay_rate":         round(delay_rate,   4),
        "cancel_rate":        round(cancel_rate,  4),
        "divert_rate":        round(divert_rate,  4),
        "weather_share":      round(weather_share, 4),
        "carrier_share":      round(carrier_share, 4),
        "nas_share":          round(nas_share,     4),
        "label_delayed": label,
        **weather,
    }

def main():
    print(f"Connecting to Kafka at {KAFKA_BROKER} ...")
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"Loading dataset from {DATA_PATH} ...")
    df = load_dataset(DATA_PATH)
    print(f"Dataset loaded: {len(df)} records")

    sent = 0
    while True:
        shuffled = df.sample(frac=1).reset_index(drop=True)
        for _, row in shuffled.iterrows():
            msg = build_message(row)
            producer.send(KAFKA_TOPIC, value=msg)
            sent += 1
            if sent % 100 == 0:
                print(f"[{datetime.utcnow().isoformat()}] Sent {sent} messages")
            time.sleep(random.uniform(SLEEP_MIN, SLEEP_MAX))

if __name__ == "__main__":
    main()
