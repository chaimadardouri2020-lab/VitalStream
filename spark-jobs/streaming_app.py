"""
VitalStream - Application Spark Structured Streaming (Jobs 1, 2 et 3)

Job 1 : nettoyage / validation (vitals.raw -> flux propre ; rebuts -> vitals.dlq)
Job 2 : agregats en fenetres glissantes 1 min (pas 10 s) et 5 min (pas 1 min)
Job 3 : alertes par seuils (alerts) ; z-score (F6) a ajouter ensuite

Lancement (exemple, dans le conteneur Spark) :
  spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
    /opt/spark-jobs/streaming_app.py
Prerequis : pip install pymongo pyyaml dans l'image Spark.
"""
import os
from functools import reduce

from pyspark.sql import SparkSession, functions as F, types as T

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "vitalstream")
CHK = os.getenv("CHECKPOINT_DIR", "/tmp/chk")
WATERMARK = "30 seconds"

# --- Seuils (cahier des charges, tableau 3.1) -------------------------------
# A remplacer par la lecture de config/thresholds.yaml (adapter a ta structure)
THRESHOLDS = {
    "heart_rate":  dict(w_hi=110, w_lo=50,   c_hi=130, c_lo=40),
    "spo2":        dict(w_lo=94, c_lo=90),
    "temperature": dict(w_hi=38.0, w_lo=35.5, c_hi=39.5, c_lo=35.0),
    "bp_sys":      dict(w_hi=160, w_lo=95,   c_hi=180, c_lo=85),
    "resp_rate":   dict(w_hi=24, w_lo=10,    c_hi=30, c_lo=8),
}
# Plages plausibles : au-dela, la mesure est consideree corrompue -> DLQ
PLAUSIBLE = {
    "heart_rate": (20, 250), "spo2": (50, 100), "temperature": (30, 45),
    "bp_sys": (50, 260), "bp_dia": (30, 160), "resp_rate": (4, 60),
}

SCHEMA = T.StructType([
    T.StructField("patient_id", T.StringType()),
    T.StructField("device_id", T.StringType()),
    T.StructField("ts", T.StringType()),
    T.StructField("heart_rate", T.IntegerType()),
    T.StructField("spo2", T.DoubleType()),
    T.StructField("temperature", T.DoubleType()),
    T.StructField("bp_sys", T.IntegerType()),
    T.StructField("bp_dia", T.IntegerType()),
    T.StructField("resp_rate", T.IntegerType()),
    T.StructField("ward", T.StringType()),
    T.StructField("battery", T.IntegerType()),
])

spark = SparkSession.builder.appName("vitalstream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


# --- Ecriture MongoDB (upsert idempotent) via foreachBatch ------------------
def mongo_sink(collection, key_fields):
    def _write(batch_df, batch_id):
        from pymongo import MongoClient, UpdateOne
        rows = [r.asDict(recursive=True) for r in batch_df.collect()]
        if not rows:
            return
        ops = [UpdateOne({k: r[k] for k in key_fields}, {"$set": r}, upsert=True)
               for r in rows]
        client = MongoClient(MONGO_URI)
        try:
            client[MONGO_DB][collection].bulk_write(ops, ordered=False)
        finally:
            client.close()
    return _write


def to_kafka(df, topic, key_col, name):
    """Ecrit un DataFrame vers Kafka (value = JSON de toutes les colonnes)."""
    out = df.select(
        F.col(key_col).cast("string").alias("key"),
        F.to_json(F.struct(*df.columns)).alias("value"),
    )
    return (out.writeStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("topic", topic)
            .option("checkpointLocation", f"{CHK}/{name}")
            .outputMode("append").start())


# =========================== JOB 1 : nettoyage ==============================
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", "vitals.raw")
       .option("startingOffsets", "latest")
       .option("failOnDataLoss", "false")
       .load())

parsed = (raw.select(F.col("value").cast("string").alias("json"))
          .withColumn("v", F.from_json("json", SCHEMA)))

valid_cond = (F.col("v").isNotNull()
              & F.col("v.patient_id").isNotNull()
              & F.to_timestamp("v.ts").isNotNull())
for col, (lo, hi) in PLAUSIBLE.items():
    valid_cond = valid_cond & F.col(f"v.{col}").between(lo, hi)

# Rebuts -> vitals.dlq (message brut conserve, sans cle)
dlq = (parsed.filter(~valid_cond)
       .select(F.col("json").alias("value")))
q_dlq = (dlq.writeStream.format("kafka")
         .option("kafka.bootstrap.servers", KAFKA)
         .option("topic", "vitals.dlq")
         .option("checkpointLocation", f"{CHK}/dlq")
         .outputMode("append").start())

# Flux propre : parsing, horodatage evenement, deduplication (patient_id, ts)
clean = (parsed.filter(valid_cond).select("v.*")
         .withColumn("ts_event", F.to_timestamp("ts"))
         .withWatermark("ts_event", WATERMARK)
         .dropDuplicates(["patient_id", "ts_event"]))


# =========================== JOB 2 : agregats ===============================
def build_agg(window_dur, slide, label):
    agg = (clean.groupBy(F.window("ts_event", window_dur, slide), "patient_id")
           .agg(F.first("ward").alias("ward"),
                F.avg("heart_rate").alias("hr_avg"),
                F.min("heart_rate").alias("hr_min"),
                F.max("heart_rate").alias("hr_max"),
                F.avg("spo2").alias("spo2_avg"),
                F.min("spo2").alias("spo2_min"),
                F.max("spo2").alias("spo2_max"),
                F.avg("temperature").alias("temp_avg"),
                F.min("temperature").alias("temp_min"),
                F.max("temperature").alias("temp_max"),
                F.avg("bp_sys").alias("bp_sys_avg"),
                F.avg("bp_dia").alias("bp_dia_avg"),
                F.avg("resp_rate").alias("rr_avg"),
                F.count("*").alias("n"))
           .select(F.col("window.start").alias("window_start"),
                   F.col("window.end").alias("window_end"),
                   F.lit(label).alias("window_size"),
                   "*")
           .drop("window"))
    return agg


for dur, slide, label in [("1 minute", "10 seconds", "1m"),
                          ("5 minutes", "1 minute", "5m")]:
    agg = build_agg(dur, slide, label)
    # append : une fenetre n'est emise qu'une fois, apres fermeture (watermark)
    to_kafka(agg.withColumn("window_start", F.date_format("window_start", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
                .withColumn("window_end", F.date_format("window_end", "yyyy-MM-dd'T'HH:mm:ss'Z'")),
             "vitals.agg", "patient_id", f"agg_kafka_{label}")
    (agg.writeStream.foreachBatch(
        mongo_sink("vitals_agg", ["patient_id", "window_start", "window_size"]))
     .option("checkpointLocation", f"{CHK}/agg_mongo_{label}")
     .outputMode("append").start())


# =========================== JOB 3 : alertes ================================
def severity_expr(col, t):
    c = F.col(col)
    crit = [c > t["c_hi"]] if "c_hi" in t else []
    crit += [c < t["c_lo"]] if "c_lo" in t else []
    warn = [c > t["w_hi"]] if "w_hi" in t else []
    warn += [c < t["w_lo"]] if "w_lo" in t else []
    crit_c = reduce(lambda a, b: a | b, crit)
    warn_c = reduce(lambda a, b: a | b, warn)
    return F.when(crit_c, "critical").when(warn_c, "warning")


# Une ligne par (mesure, constante) evaluee, puis on garde les depassements
per_metric = [
    F.struct(F.lit(m).alias("metric"),
             F.col(m).cast("double").alias("value"),
             severity_expr(m, t).alias("severity"))
    for m, t in THRESHOLDS.items()
]
alerts = (clean.withColumn("m", F.explode(F.array(*per_metric)))
          .filter(F.col("m.severity").isNotNull())
          .select("patient_id", "ward",
                  F.date_format("ts_event", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("ts"),
                  F.col("m.metric").alias("metric"),
                  F.col("m.value").alias("value"),
                  F.col("m.severity").alias("severity"),
                  F.concat_ws("_", F.col("m.metric"), F.col("m.severity")).alias("rule"),
                  F.lit("rule").alias("source"),
                  F.lit("open").alias("status")))

to_kafka(alerts, "alerts", "patient_id", "alerts_kafka")
(alerts.writeStream.foreachBatch(
    mongo_sink("alerts", ["patient_id", "ts", "metric"]))
 .option("checkpointLocation", f"{CHK}/alerts_mongo")
 .outputMode("append").start())

spark.streams.awaitAnyTermination()