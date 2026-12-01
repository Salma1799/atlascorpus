"""Pipeline Kappa en médaillon (Spark Structured Streaming).

Un seul chemin de traitement, alimenté uniquement par Kafka :
  Kafka (raw.web) --> BRONZE (brut, append)
  BRONZE (flux Delta) --> foreachBatch :
        nettoyage + masquage PII --> règles + Great Expectations
        --> QUARANTAINE (lignes rejetées) | SILVER (lignes valides + langue prédite)
        --> GOLD (Darija sûre, dédoublonnée par MERGE)

Rejeu Kappa : supprimer lake/ (checkpoints + tables) puis relancer -> tout est relu depuis l'offset 0.
"""
import time
from pyspark.sql import functions as F
from config import settings as S
from spark.common import get_spark, append, upsert_new
from spark import transforms as T
from spark.quality import validate_batch


def start_bronze(spark):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", S.KAFKA_BOOTSTRAP)
           .option("subscribe", S.KAFKA_TOPIC)
           .option("startingOffsets", "earliest")          # Kappa : on peut toujours tout relire
           .option("failOnDataLoss", "false")
           .load())
    bronze = raw.select(F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"),
                        "topic", "partition", F.col("offset").alias("kafka_offset"),
                        F.col("timestamp").alias("kafka_ts"), F.current_timestamp().alias("ingested_at"))
    return (bronze.writeStream.format(S.LAKE_FORMAT).outputMode("append")
            .option("checkpointLocation", f"{S.CHECKPOINTS}/bronze")
            .trigger(processingTime="10 seconds").queryName("bronze").start(S.BRONZE))


def process_batch(batch_df, batch_id: int):
    spark = batch_df.sparkSession
    t0 = time.time()
    df = T.apply_rules(T.clean_and_mask(T.parse_bronze(batch_df))).persist()
    n = df.count()
    if n == 0:
        df.unpersist(); return

    sample = df.limit(5000).select("doc_id", "text", "url", "ecriture").toPandas()
    q = validate_batch(sample, batch_id)

    rejected = df.where(F.col("reject_reason").isNotNull()).withColumn("processed_at", F.current_timestamp())
    append(rejected.select("doc_id", "source_id", "url", "text", "collected_at", "reject_reason", "processed_at"),
           S.QUARANTINE)

    valid = df.where(F.col("reject_reason").isNull())
    silver = T.classify(valid).withColumn("processed_at", F.current_timestamp()).select(*T.SILVER_COLS).persist()
    append(silver, S.SILVER)
    upsert_new(spark, T.to_gold(silver), S.GOLD, key="text_hash")

    n_ok = silver.count()
    log = spark.createDataFrame([(int(batch_id), n, n_ok, n - n_ok, q.get("success"), q.get("n_failed", 0),
                                  round(time.time() - t0, 2))],
                                "batch_id INT, n_rows INT, n_silver INT, n_quarantine INT, "
                                "ge_success BOOLEAN, ge_failed INT, seconds DOUBLE")
    append(log.withColumn("logged_at", F.current_timestamp()), S.QUALITY_LOG)
    print(f"[lot {batch_id}] {n} docs -> silver {n_ok}, quarantaine {n - n_ok}, "
          f"GE {'OK' if q.get('success') else 'ÉCHECS=' + str(q.get('n_failed'))}, {time.time() - t0:.1f}s")
    silver.unpersist(); df.unpersist()


def start_refine(spark):
    bronze_stream = spark.readStream.format(S.LAKE_FORMAT).load(S.BRONZE)
    return (bronze_stream.writeStream.foreachBatch(process_batch)
            .option("checkpointLocation", f"{S.CHECKPOINTS}/refine")
            .trigger(processingTime="15 seconds").queryName("silver_gold").start())


def main():
    spark = get_spark("atlas-stream", with_kafka=True)
    q1 = start_bronze(spark)
    from spark.common import table_exists
    while not table_exists(spark, S.BRONZE):        # attendre le premier lot Bronze
        print("En attente des premières données Bronze..."); time.sleep(10)
    q2 = start_refine(spark)
    print("Streaming démarré : Spark UI sur http://localhost:4040")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
