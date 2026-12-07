"""Pipeline Kappa en médaillon (Spark Structured Streaming) — un seul chemin, alimenté par Kafka.

  Kafka raw.web (producteur, Avro) ┐
  Kafka raw.rss (NiFi)             ├─> BRONZE (brut, append, horodatage + source + topic)
  Kafka raw.wet (NiFi)             ┘
  Kafka registry.public.sources (Debezium CDC) ──> BRONZE registry_cdc

  BRONZE (flux Delta) --> foreachBatch :
        décodage par topic -> nettoyage + masquage PII -> règles + Great Expectations
        --> QUARANTAINE | SILVER (dédupliqué par doc_id, langue prédite)
        --> GOLD (Darija sûre, dédoublonnée par empreinte du texte)

Rejeu Kappa : scripts/replay.sh (tables + checkpoints supprimés, tout est relu depuis l'offset 0).
"""
import os, threading, time
from pyspark.sql import functions as F
from config import settings as S
from spark.common import get_spark, append, upsert_new, table_exists
from spark import transforms as T
from spark.quality import validate_batch
from spark import metrics


def kafka_stream(spark, **subscription):
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", S.KAFKA_BOOTSTRAP)
              .option("startingOffsets", "earliest")       # Kappa : on peut toujours tout relire
              .option("failOnDataLoss", "false")
              .option("maxOffsetsPerTrigger", os.environ.get("MAX_OFFSETS_PER_TRIGGER", "2000")))
    for k, v in subscription.items():
        reader = reader.option(k, v)
    return reader.load()


def start_bronze(spark):
    raw = kafka_stream(spark, subscribePattern=S.RAW_TOPICS_PATTERN)
    bronze = raw.select(F.col("key").cast("string").alias("key"),
                        F.col("value").cast("string").alias("value"),      # JSON / XML / WARC lisibles
                        F.col("value").alias("value_bin"),                 # octets exacts (Avro), sans perte
                        "topic", "partition", F.col("offset").alias("kafka_offset"),
                        F.col("timestamp").alias("kafka_ts"), F.current_timestamp().alias("ingested_at"))
    return (bronze.writeStream.format(S.LAKE_FORMAT).outputMode("append")
            .option("checkpointLocation", f"{S.CHECKPOINTS}/bronze").option("mergeSchema", "true")
            .trigger(processingTime="10 seconds").queryName("bronze").start(S.BRONZE))


def start_bronze_registry(spark):
    """Événements CDC du registre des sources (Debezium) conservés en Bronze : historique des décisions."""
    raw = kafka_stream(spark, subscribe=S.REGISTRY_CDC_TOPIC)
    cdc = raw.select(F.col("value").cast("string").alias("value"), "topic", "partition",
                     F.col("offset").alias("kafka_offset"), F.col("timestamp").alias("kafka_ts"),
                     F.current_timestamp().alias("ingested_at"))
    return (cdc.writeStream.format(S.LAKE_FORMAT).outputMode("append")
            .option("checkpointLocation", f"{S.CHECKPOINTS}/bronze_registry")
            .trigger(processingTime="30 seconds").queryName("bronze_registry").start(S.BRONZE_REGISTRY))


def process_batch(batch_df, batch_id: int):
    spark = batch_df.sparkSession
    t0 = time.time()
    df = T.apply_rules(T.clean_and_mask(T.parse_bronze(batch_df))).persist()
    n = df.count()
    if n == 0:
        df.unpersist(); return

    sample = df.limit(2000).select("doc_id", "text", "url", "ecriture").toPandas()
    q = validate_batch(sample, batch_id)

    rejected = df.where(F.col("reject_reason").isNotNull()).withColumn("processed_at", F.current_timestamp())
    append(rejected.select("doc_id", "source_id", "url", "text", "collected_at", "reject_reason", "processed_at"),
           S.QUARANTINE)

    valid = df.where(F.col("reject_reason").isNull()).dropDuplicates(["doc_id"])     # Silver dédupliqué
    silver = T.classify(valid).withColumn("processed_at", F.current_timestamp()).select(*T.SILVER_COLS).persist()
    upsert_new(spark, silver, S.SILVER, key="doc_id")
    gold = T.to_gold(silver).persist()
    upsert_new(spark, gold, S.GOLD, key="text_hash")

    n_ok, n_gold = silver.count(), gold.count()
    log = spark.createDataFrame([(int(batch_id), n, n_ok, n - n_ok, q.get("success"), q.get("n_failed", 0),
                                  round(time.time() - t0, 2))],
                                "batch_id INT, n_rows INT, n_silver INT, n_quarantine INT, "
                                "ge_success BOOLEAN, ge_failed INT, seconds DOUBLE")
    append(log.withColumn("logged_at", F.current_timestamp()), S.QUALITY_LOG)
    metrics.push_batch({"bronze_lu": n, "silver": n_ok, "quarantaine": n - n_ok, "gold_candidats": n_gold},
                       q.get("success"))
    print(f"[lot {batch_id}] {n} docs -> silver {n_ok}, quarantaine {n - n_ok}, gold {n_gold}, "
          f"GE {'OK' if q.get('success') else 'ÉCHECS=' + str(q.get('n_failed'))}, {time.time() - t0:.1f}s")
    gold.unpersist(); silver.unpersist(); df.unpersist()


def start_refine(spark):
    bronze_stream = spark.readStream.format(S.LAKE_FORMAT).option("maxFilesPerTrigger", os.environ.get("MAX_FILES_PER_TRIGGER", "4")).load(S.BRONZE)
    return (bronze_stream.writeStream.foreachBatch(process_batch)
            .option("checkpointLocation", f"{S.CHECKPOINTS}/refine")
            .trigger(processingTime="15 seconds").queryName("silver_gold").start())


def monitor(spark):
    while True:
        metrics.push_query_progress(spark.streams.active)
        time.sleep(10)


def main():
    spark = get_spark("atlas-stream", with_kafka=True)
    start_bronze(spark)
    try:
        start_bronze_registry(spark)
    except Exception as e:
        print(f"[registre CDC] non démarré : {e}")
    while not table_exists(spark, S.BRONZE):        # attendre le premier lot Bronze
        print("En attente des premières données Bronze..."); time.sleep(10)
    start_refine(spark)
    threading.Thread(target=monitor, args=(spark,), daemon=True).start()
    print("Streaming démarré : Spark UI sur http://localhost:4040")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
