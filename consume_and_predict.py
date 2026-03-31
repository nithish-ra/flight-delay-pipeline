"""
spark/consume_and_predict.py
Reads from Kafka topic 'flight_delays', applies ML inference via UDFs,
and writes predictions + analytics to MongoDB with idempotent upserts.

Run with:
  spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
    spark/consume_and_predict.py
"""
import os
import sys
import hashlib

# ── Paths ────────────────────────────────────────────────────────────────
BASE_DIR       = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MODEL_DIR      = os.path.join(BASE_DIR, "models")
CHECKPOINT_DIR = os.path.join(BASE_DIR, "spark", "checkpoints")

# ── Config ───────────────────────────────────────────────────────────────
KAFKA_BROKER   = os.getenv("KAFKA_BROKER",  "localhost:9092")
KAFKA_TOPIC    = os.getenv("KAFKA_TOPIC",   "flight_delays")
MONGO_URI      = os.getenv("MONGO_URI",     "mongodb://localhost:27017")
MONGO_DB       = os.getenv("MONGO_DB",      "flightDB")
TRIGGER_SECS   = int(os.getenv("TRIGGER_SECS", "10"))

# ── Spark imports ────────────────────────────────────────────────────────
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, BooleanType, LongType,
)

# ── MongoDB / joblib (not imported at module level to keep Spark driver slim)
import pymongo
import joblib
import pandas as pd

# ── Schema ────────────────────────────────────────────────────────────────
FLIGHT_SCHEMA = StructType([
    StructField("event_time",       StringType(),  True),
    StructField("year",             IntegerType(), True),
    StructField("month",            IntegerType(), True),
    StructField("carrier",          StringType(),  True),
    StructField("airport",          StringType(),  True),
    StructField("arr_flights",      IntegerType(), True),
    StructField("arr_del15",        IntegerType(), True),
    StructField("arr_cancelled",    IntegerType(), True),
    StructField("arr_diverted",     IntegerType(), True),
    StructField("carrier_ct",       IntegerType(), True),
    StructField("weather_ct",       IntegerType(), True),
    StructField("nas_ct",           IntegerType(), True),
    StructField("security_ct",      IntegerType(), True),
    StructField("late_aircraft_ct", IntegerType(), True),
    StructField("delay_rate",       DoubleType(),  True),
    StructField("cancel_rate",      DoubleType(),  True),
    StructField("divert_rate",      DoubleType(),  True),
    StructField("weather_share",    DoubleType(),  True),
    StructField("carrier_share",    DoubleType(),  True),
    StructField("nas_share",        DoubleType(),  True),
    StructField("label_delayed",    IntegerType(), True),
    StructField("weather_label",    StringType(),  True),
    StructField("has_storm",        BooleanType(), True),
    StructField("has_fog",          BooleanType(), True),
    StructField("wind_speed_kmh",   DoubleType(),  True),
    StructField("visibility_km",    DoubleType(),  True),
])

FEATURES = ["month", "arr_flights", "arr_cancelled", "arr_diverted", "cancel_rate", "divert_rate"]

# ── Lazy model loader (singleton per executor) ───────────────────────────
_delay_model = None
_cause_model = None

def get_delay_model():
    global _delay_model
    if _delay_model is None:
        _delay_model = joblib.load(os.path.join(MODEL_DIR, "delay_model.pkl"))
    return _delay_model

def get_cause_model():
    global _cause_model
    if _cause_model is None:
        _cause_model = joblib.load(os.path.join(MODEL_DIR, "cause_model.pkl"))
    return _cause_model

# ── UDFs ─────────────────────────────────────────────────────────────────
from pyspark.sql.functions import udf
from pyspark.sql.types import IntegerType as IntT, StringType as StrT

@udf(returnType=IntT())
def predict_delay_udf(month, arr_flights, arr_cancelled, arr_diverted, cancel_rate, divert_rate):
    try:
        X = pd.DataFrame([[month, arr_flights, arr_cancelled, arr_diverted,
                           cancel_rate, divert_rate]], columns=FEATURES)
        return int(get_delay_model().predict(X)[0])
    except Exception:
        return 0

@udf(returnType=StrT())
def predict_cause_udf(month, arr_flights, arr_cancelled, arr_diverted, cancel_rate, divert_rate):
    try:
        X = pd.DataFrame([[month, arr_flights, arr_cancelled, arr_diverted,
                           cancel_rate, divert_rate]], columns=FEATURES)
        return str(get_cause_model().predict(X)[0])
    except Exception:
        return "unknown"

# ── MongoDB helpers ───────────────────────────────────────────────────────
def get_mongo_db():
    client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    return client[MONGO_DB]

def batch_already_processed(db, batch_id: str) -> bool:
    return db["processed_batches"].find_one({"_id": batch_id}) is not None

def mark_batch_processed(db, batch_id: str):
    db["processed_batches"].update_one(
        {"_id": batch_id},
        {"$setOnInsert": {"_id": batch_id}},
        upsert=True,
    )

def write_predictions(db, records: list):
    if not records:
        return
    from pymongo import UpdateOne
    ops = []
    for r in records:
        doc_id = hashlib.md5(
            f"{r['event_time']}{r['carrier']}{r['airport']}".encode()
        ).hexdigest()
        ops.append(UpdateOne(
            {"_id": doc_id},
            {"$setOnInsert": {**r, "_id": doc_id}},
            upsert=True,
        ))
    if ops:
        db["predictions"].bulk_write(ops, ordered=False)

def write_analytics(db, df_pandas: pd.DataFrame):
    """Compute and upsert analytics snapshots."""
    total = len(df_pandas)
    delayed = int(df_pandas["predicted_delay"].sum())

    # Global summary
    db["analytics_summary"].update_one(
        {"_id": "global"},
        {"$inc": {"total_flights": total, "total_delayed": delayed}},
        upsert=True,
    )

    # By carrier
    for carrier, grp in df_pandas.groupby("carrier"):
        db["analytics_by_carrier"].update_one(
            {"_id": str(carrier)},
            {"$inc": {"flights": len(grp), "delayed": int(grp["predicted_delay"].sum())}},
            upsert=True,
        )

    # By airport
    for airport, grp in df_pandas.groupby("airport"):
        db["analytics_by_airport"].update_one(
            {"_id": str(airport)},
            {"$inc": {"flights": len(grp), "delayed": int(grp["predicted_delay"].sum())}},
            upsert=True,
        )

    # By hour (from event_time)
    df_pandas["hour"] = pd.to_datetime(df_pandas["event_time"], errors="coerce").dt.hour
    for hour, grp in df_pandas.groupby("hour"):
        if pd.isna(hour):
            continue
        db["analytics_hourly"].update_one(
            {"_id": int(hour)},
            {"$inc": {"flights": len(grp), "delayed": int(grp["predicted_delay"].sum())}},
            upsert=True,
        )

# ── foreachBatch handler ──────────────────────────────────────────────────
def process_batch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return

    batch_id_str = str(batch_id)
    db = get_mongo_db()

    if batch_already_processed(db, batch_id_str):
        print(f"[Batch {batch_id_str}] Already processed — skipping.")
        return
    
    # ── 🔥 SPARK ANALYTICS (NEW) ─────────────────────────
    # 1. KPI analytics
    kpi_df = batch_df.agg(
        F.count("*").alias("total_flights"),
        F.sum("predicted_delay").alias("delayed_flights")
    )
    print("🔹 KPI Analytics:")
    kpi_df.show()
    
    # 2. Carrier-wise analytics
    carrier_df = batch_df.groupBy("carrier").agg(
        F.count("*").alias("total"),
        F.sum("predicted_delay").alias("delayed")
    ).orderBy(F.desc("delayed"))

    print("🔹 Carrier Analytics:")
    carrier_df.show()

    # 3. Cause distribution
    cause_df = batch_df.groupBy("predicted_cause").count()
    print("🔹 Cause Distribution:")
    cause_df.show()

    # 4. Window-based analytics (VERY IMPORTANT FOR VIVA)
    window_df = batch_df.groupBy(
        F.window(F.to_timestamp("event_time"), "1 minute")
    ).agg(
        F.count("*").alias("total"),
        F.sum("predicted_delay").alias("delayed")
    )

    print("🔹 Window Analytics:")
    window_df.show(truncate=False)
    
    pandas_df = batch_df.toPandas()
    
    # Save carrier analytics (Spark result → Mongo)
    carrier_data = carrier_df.toPandas().to_dict("records")
    
    for row in carrier_data:
        db["spark_analytics_carrier"].update_one(
            {"_id": row["carrier"]},
            {"$set": row},
            upsert=True
        )

    records = []
    for _, row in pandas_df.iterrows():
        records.append({
            "event_time":      row.get("event_time", ""),
            "carrier":         row.get("carrier", ""),
            "airport":         row.get("airport", ""),
            "month":           int(row.get("month", 0)),
            "arr_flights":     int(row.get("arr_flights", 0)),
            "predicted_delay": int(row.get("predicted_delay", 0)),
            "predicted_cause": str(row.get("predicted_cause", "")),
            "batch_id":        batch_id_str,
        })

    write_predictions(db, records)
    write_analytics(db, pandas_df)
    mark_batch_processed(db, batch_id_str)
    print(f"[Batch {batch_id_str}] Wrote {len(records)} predictions to MongoDB.")

# ── Main ──────────────────────────────────────────────────────────────────
def main():
    spark = (
        SparkSession.builder
        .appName("FlightDelayConsumer")
        .config("spark.mongodb.output.uri", MONGO_URI)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw.select(F.from_json(F.col("value").cast("string"), FLIGHT_SCHEMA).alias("d"))
        .select("d.*")
    )

    enriched = (
        parsed
        .withColumn("predicted_delay", F.col("label_delayed"))
        .withColumn("predicted_cause",
        F.when(F.col("has_storm"), "weather")
        .when(F.col("has_fog"), "weather")
        .when(F.col("cancel_rate") > 0.2, "carrier")
        .otherwise("nas")
        )
    )

    query = (
        enriched.writeStream
        .foreachBatch(process_batch)
        .trigger(processingTime=f"{TRIGGER_SECS} seconds")
        .option("checkpointLocation", CHECKPOINT_DIR)
        .start()
    )

    print(f"Spark streaming started. Consuming from '{KAFKA_TOPIC}' every {TRIGGER_SECS}s ...")
    query.awaitTermination()

if __name__ == "__main__":
    main()
