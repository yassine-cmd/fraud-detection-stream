"""streaming_job.py - Apache Spark Structured Streaming avec scoring ML et idempotence MongoDB.

Fonctionne aussi bien :
- En conteneur Docker (via docker compose et le cluster spark-master / spark-worker)
- En local sur la machine hote (via PySpark en local avec Kafka et MongoDB exposes)

Le scoring est applique par une pandas_udf distribuee sur les executers Spark.
Le modele composite (preprocessing + classifieur + seuil + version) est charge
depuis model.joblib et diffuse via une variable broadcast.
"""

import os
import time
from datetime import datetime, timezone

import joblib
import pandas as pd
from pymongo import MongoClient, UpdateOne
from pymongo.errors import DuplicateKeyError

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

# ---------- Configuration (priorite aux variables d'environnement) ----------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "transactions_stream")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "fraud")
MONGO_ENABLED = os.getenv("MONGO_ENABLED", "true").lower() == "true"
MODEL_PATH = os.getenv("MODEL_PATH", "ml/artifacts/model.joblib")
CHECKPOINT = os.path.join(os.getenv("CHECKPOINT_DIR", "./checkpoint"), "stream_v2")
TRIGGER_SECONDS = os.getenv("TRIGGER_SECONDS", "1")
MAX_OFFSETS = os.getenv("MAX_OFFSETS_PER_TRIGGER", "2000")

FEATURE_COLS = [
    "step",
    "type",
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
]

# Schema conforme au contrat kafka_message.schema.json
SCHEMA = StructType(
    [
        StructField("transaction_id", StringType()),
        StructField("step", LongType()),
        StructField("type", StringType()),
        StructField("amount", DoubleType()),
        StructField("nameOrig", StringType()),
        StructField("oldbalanceOrg", DoubleType()),
        StructField("newbalanceOrig", DoubleType()),
        StructField("nameDest", StringType()),
        StructField("oldbalanceDest", DoubleType()),
        StructField("newbalanceDest", DoubleType()),
        StructField("produced_at", StringType()),
    ]
)

GLOBAL_MODEL = None
GLOBAL_MONGO = None
_EXECUTOR_MONGO = {}


def get_mongo_db(uri: str = MONGO_URI, db_name: str = MONGO_DB):
    global GLOBAL_MONGO
    client = _EXECUTOR_MONGO.get(uri)
    if client is None:
        client = MongoClient(
            uri,
            connectTimeoutMS=5000,
            serverSelectionTimeoutMS=5000,
            maxPoolSize=32,
        )
        _EXECUTOR_MONGO[uri] = client
    if uri == MONGO_URI:
        GLOBAL_MONGO = client
    return client[db_name]


def load_model():
    global GLOBAL_MODEL
    if GLOBAL_MODEL is not None:
        return GLOBAL_MODEL

    candidates = [
        MODEL_PATH,
        "/models/model.joblib",
        "ml/artifacts/model.joblib",
        "../ml/artifacts/model.joblib",
        "../../ml/artifacts/model.joblib",
    ]
    for path in candidates:
        if os.path.exists(path):
            try:
                GLOBAL_MODEL = joblib.load(path)
                print(f"[Spark ML] Modele charge avec succes depuis {path}", flush=True)
                return GLOBAL_MODEL
            except Exception as e:
                print(f"[Spark ML] Erreur chargement modele depuis {path}: {e}", flush=True)

    print(
        "[Spark ML WARN] Aucun modele joblib trouve. Ingestion avec fallback heuristique.",
        flush=True,
    )
    return None


def parse_iso(ts_str):
    if ts_str is None:
        return datetime.now(timezone.utc)
    try:
        if pd.isna(ts_str):
            return datetime.now(timezone.utc)
    except (TypeError, ValueError):
        pass
    try:
        clean_ts = str(ts_str).replace("Z", "+00:00")
        parsed = datetime.fromisoformat(clean_ts)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed
    except Exception:
        return datetime.now(timezone.utc)


def safe_float(value, default=0.0):
    try:
        if value is None or pd.isna(value):
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def safe_int(value, default=1):
    try:
        if value is None or pd.isna(value):
            return default
        return int(value)
    except (TypeError, ValueError):
        return default


def safe_str(value, default=""):
    if value is None:
        return default
    try:
        if pd.isna(value):
            return default
    except (TypeError, ValueError):
        pass
    text = str(value)
    return default if text.lower() == "nan" else text


def make_score_udf(model_bc):
    """Construit la pandas_udf de scoring a partir du modele diffuse."""

    @F.pandas_udf(DoubleType())
    def _score(
        step: pd.Series,
        op_type: pd.Series,
        amount: pd.Series,
        oldbalanceOrg: pd.Series,
        newbalanceOrig: pd.Series,
        oldbalanceDest: pd.Series,
        newbalanceDest: pd.Series,
    ) -> pd.Series:
        index = step.index
        model = model_bc.value if model_bc is not None else None

        if model is None:
            probabilities = []
            for i in range(len(step)):
                tx_type = safe_str(op_type.iloc[i], "TRANSFER")
                tx_amount = safe_float(amount.iloc[i], 0.0)
                tx_new_orig = safe_float(newbalanceOrig.iloc[i], 0.0)
                suspicious = (
                    tx_type in ("TRANSFER", "CASH_OUT")
                    and tx_amount > 100000.0
                    and tx_new_orig == 0.0
                )
                probabilities.append(0.95 if suspicious else 0.01)
            return pd.Series(probabilities, index=index, dtype="float64")

        features = pd.DataFrame(
            {
                "step": step.fillna(1).astype("int64"),
                "type": op_type.fillna("TRANSFER").astype(str),
                "amount": amount.fillna(0.0).astype("float64"),
                "oldbalanceOrg": oldbalanceOrg.fillna(0.0).astype("float64"),
                "newbalanceOrig": newbalanceOrig.fillna(0.0).astype("float64"),
                "oldbalanceDest": oldbalanceDest.fillna(0.0).astype("float64"),
                "newbalanceDest": newbalanceDest.fillna(0.0).astype("float64"),
            },
            index=index,
        )
        probabilities = model.predict_proba(features[FEATURE_COLS])[:, 1]
        return pd.Series(probabilities, index=index, dtype="float64")

    return _score


def _tx_update(transaction_id, tx_doc):
    """Upsert d'une transaction avec latence calculee cote MongoDB.

    Le pipeline d'update en deux etapes mesure l'ecriture effective ($$NOW)
    sans second round-trip vers MongoDB. `pipeline_latency_ms` devient donc
    un vrai `produced_at -> written_at` pour les documents de streaming.
    """
    return UpdateOne(
        {"_id": transaction_id},
        [
            {"$set": tx_doc},
            {
                "$set": {
                    "written_at": "$$NOW",
                    "pipeline_latency_ms": {
                        "$toDouble": {
                            "$max": [0, {"$subtract": ["$$NOW", "$produced_at"]}]
                        }
                    },
                }
            },
        ],
        upsert=True,
    )


def make_process_batch(threshold: float, model_version: str):
    """Construit le handler foreachBatch avec scoring + ecritures en une seule passe."""

    mongo_enabled = MONGO_ENABLED
    mongo_uri = MONGO_URI
    mongo_db_name = MONGO_DB

    def process_batch(batch_df, batch_id):
        """Execute pour chaque micro-batch Spark Structured Streaming."""
        t0 = time.perf_counter()
        valid_df = batch_df.filter(
            F.col("transaction_id").isNotNull() & F.col("transaction_id").startswith("tx_")
        )

        now_utc = datetime.now(timezone.utc)
        scored_at_iso = now_utc.isoformat(timespec="milliseconds").replace("+00:00", "Z")

        def process_partition(rows):
            import math
            import pymongo
            from datetime import datetime, timezone
            from pymongo import MongoClient, UpdateOne

            part_db = None
            if mongo_enabled:
                clients = getattr(pymongo, "_sentinel_mongo_clients", None)
                if clients is None:
                    clients = {}
                    setattr(pymongo, "_sentinel_mongo_clients", clients)
                client = clients.get(mongo_uri)
                if client is None:
                    client = MongoClient(
                        mongo_uri,
                        connectTimeoutMS=5000,
                        serverSelectionTimeoutMS=5000,
                        maxPoolSize=16,
                    )
                    clients[mongo_uri] = client
                part_db = client[mongo_db_name]

            def _flt(val, default=0.0):
                try:
                    if val is None:
                        return default
                    f = float(val)
                    return default if math.isnan(f) else f
                except (TypeError, ValueError):
                    return default

            def _int(val, default=1):
                try:
                    return default if val is None else int(val)
                except (TypeError, ValueError):
                    return default

            def _str(val, default=""):
                if val is None:
                    return default
                s = str(val)
                return default if s.lower() == "nan" else s

            def _iso(val):
                if not val:
                    return now_utc
                try:
                    dt = datetime.fromisoformat(str(val).replace("Z", "+00:00"))
                    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
                except Exception:
                    return now_utc

            tx_ops = []
            alert_ops = []
            part_count = 0
            part_frauds = 0
            part_fraud_amount = 0.0

            def _flush():
                if part_db is None:
                    tx_ops.clear()
                    alert_ops.clear()
                    return
                if tx_ops:
                    part_db.transactions.bulk_write(tx_ops, ordered=False)
                    tx_ops.clear()
                if alert_ops:
                    part_db.fraud_alerts.bulk_write(alert_ops, ordered=False)
                    alert_ops.clear()

            for row in rows:
                part_count += 1
                probability = _flt(row["probability"], 0.0)
                is_fraud = bool(probability >= threshold)
                decision = "BLOCKED" if is_fraud else "ALLOWED"
                amount_val = _flt(row["amount"], 0.0)

                if is_fraud:
                    part_frauds += 1
                    part_fraud_amount += amount_val

                if part_db is not None:
                    produced_at = _iso(row["produced_at"])
                    transaction_id = _str(row["transaction_id"])
                    tx_type = _str(row["type"], "TRANSFER")
                    old_orig = _flt(row["oldbalanceOrg"], 0.0)
                    new_orig = _flt(row["newbalanceOrig"], 0.0)
                    old_dest = _flt(row["oldbalanceDest"], 0.0)
                    new_dest = _flt(row["newbalanceDest"], 0.0)
                    name_orig = _str(row["nameOrig"], "")
                    name_dest = _str(row["nameDest"], "")

                    tx_doc = {
                        "step": _int(row["step"], 1),
                        "type": tx_type,
                        "amount": amount_val,
                        "oldbalanceOrg": old_orig,
                        "newbalanceOrig": new_orig,
                        "oldbalanceDest": old_dest,
                        "newbalanceDest": new_dest,
                        "nameOrig": name_orig,
                        "nameDest": name_dest,
                        "probability": probability,
                        "threshold": threshold,
                        "is_fraud": is_fraud,
                        "decision": decision,
                        "model_version": model_version,
                        "produced_at": produced_at,
                        "scored_at": now_utc,
                        "source": "stream",
                    }
                    tx_ops.append(
                        UpdateOne(
                            {"_id": transaction_id},
                            [
                                {"$set": tx_doc},
                                {
                                    "$set": {
                                        "written_at": "$$NOW",
                                        "pipeline_latency_ms": {
                                            "$toDouble": {
                                                "$max": [
                                                    0,
                                                    {"$subtract": ["$$NOW", "$produced_at"]},
                                                ]
                                            }
                                        },
                                    }
                                },
                            ],
                            upsert=True,
                        )
                    )

                    if is_fraud:
                        alert_ops.append(
                            UpdateOne(
                                {"_id": transaction_id},
                                {
                                    "$set": {
                                        "transaction_id": transaction_id,
                                        "timestamp": scored_at_iso,
                                        "scored_at": now_utc,
                                        "type": tx_type,
                                        "amount": amount_val,
                                        "oldbalanceOrg": old_orig,
                                        "newbalanceOrig": new_orig,
                                        "oldbalanceDest": old_dest,
                                        "newbalanceDest": new_dest,
                                        "nameOrig": name_orig,
                                        "nameDest": name_dest,
                                        "probability": probability,
                                        "model_version": model_version,
                                        "decision": decision,
                                    }
                                },
                                upsert=True,
                            )
                        )

                    if len(tx_ops) >= 1000:
                        _flush()

            _flush()
            yield (part_count, part_frauds, part_fraud_amount)

        try:
            part_stats = valid_df.rdd.mapPartitions(process_partition).collect()
            total_count = sum(s[0] for s in part_stats)
            if total_count == 0:
                return

            fraud_count = sum(s[1] for s in part_stats)
            fraud_amount_total = sum(s[2] for s in part_stats)

            db = None
            if mongo_enabled:
                db = get_mongo_db(mongo_uri, mongo_db_name)
                try:
                    db.processed_batches.insert_one(
                        {
                            "_id": batch_id,
                            "processed_at": now_utc,
                            "record_count": total_count,
                        }
                    )
                except DuplicateKeyError:
                    print(
                        f"[batch {batch_id}] deja vu -> rejeu idempotent.",
                        flush=True,
                    )

                bucket_sec = (now_utc.second // 10) * 10
                bucket_key = now_utc.replace(second=bucket_sec, microsecond=0).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                )
                db.stats_buckets.update_one(
                    {"_id": batch_id},
                    {
                        "$set": {
                            "batch_id": batch_id,
                            "bucket_start": bucket_key,
                            "total_tx": total_count,
                            "total_frauds": fraud_count,
                            "fraud_amount": fraud_amount_total,
                            "model_version": model_version,
                        }
                    },
                    upsert=True,
                )

            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            mongo_state = "ON" if mongo_enabled and db is not None else "OFF"
            print(
                f"[batch {batch_id}] Traite : {total_count} tx | Fraudes : {fraud_count} "
                f"| Montant bloque : {fraud_amount_total:,.2f} $ | Duree batch : {elapsed_ms:.1f} ms "
                f"| Mongo : {mongo_state}",
                flush=True,
            )
        except Exception as e:
            print(f"[Spark Batch Error] batch {batch_id}: {e}", flush=True)
            raise

    return process_batch


def main():
    print("Demarrage Spark Streaming Job...", flush=True)
    print(f"  Kafka: {KAFKA_BOOTSTRAP} (topic={KAFKA_TOPIC})", flush=True)
    print(f"  Mongo: {MONGO_URI} (db={MONGO_DB}, enabled={MONGO_ENABLED})", flush=True)
    print(f"  Model: {MODEL_PATH}", flush=True)

    builder = (
        SparkSession.builder.appName("fraud-streaming")
        .config("spark.sql.session.timeZone", "UTC")
        # Spark 3.5.1 : spark.streaming.stopGracefullyOnShutdown ne s'applique
        # qu'aux DStreams. Pour Structured Streaming, stopTimeout laisse au
        # micro-batch en cours le temps de se terminer proprement.
        .config("spark.sql.streaming.stopTimeout", "30000")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.execution.arrow.maxRecordsPerBatch", "10000")
    )

    # Si le job n'est pas lance via spark-submit avec --master explicite
    if "SPARK_MASTER" in os.environ:
        builder = builder.master(os.environ["SPARK_MASTER"])

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    model = load_model()
    threshold = float(getattr(model, "threshold", 0.5)) if model is not None else 0.5
    model_version = (
        str(getattr(model, "model_version", "v1.0.0-fallback"))
        if model is not None
        else "v1.0.0-fallback"
    )
    model_bc = spark.sparkContext.broadcast(model) if model is not None else None
    print(f"  Seuil de decision: {threshold} | Version modele: {model_version}", flush=True)

    score_udf = make_score_udf(model_bc)

    # Lecture Kafka
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS)
        .load()
    )

    # Parsing JSON + scoring distribue via pandas_udf
    parsed = (
        raw.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_json"),
            F.col("partition"),
            F.col("offset"),
        )
        .withColumn("data", F.from_json("raw_json", SCHEMA))
        .select("kafka_key", "data.*")
        .withColumn(
            "probability",
            score_udf(
                F.col("step"),
                F.col("type"),
                F.col("amount"),
                F.col("oldbalanceOrg"),
                F.col("newbalanceOrig"),
                F.col("oldbalanceDest"),
                F.col("newbalanceDest"),
            ),
        )
    )

    # Lancement Structured Streaming foreachBatch
    batch_handler = make_process_batch(threshold=threshold, model_version=model_version)
    query = (
        parsed.writeStream.foreachBatch(batch_handler)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime=f"{TRIGGER_SECONDS} seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
