"""Création de la session Spark (Delta Lake + connecteur Kafka) et utilitaires d'écriture."""
import os
from pyspark.sql import SparkSession, DataFrame
from config import settings as S

SPARK_VERSION = "3.5.3"
KAFKA_PKG = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}"


def get_spark(app_name: str, with_kafka: bool = False) -> SparkSession:
    builder = (SparkSession.builder.appName(app_name)
               .master(os.environ.get("SPARK_MASTER", "local[*]"))
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.ui.showConsoleProgress", "false"))
    if S.LAKE_FORMAT == "delta":
        from delta import configure_spark_with_delta_pip
        builder = (builder
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                   .config("spark.databricks.delta.retentionDurationCheck.enabled", "false"))
        spark = configure_spark_with_delta_pip(builder, extra_packages=[KAFKA_PKG] if with_kafka else []).getOrCreate()
    else:
        if with_kafka:
            builder = builder.config("spark.jars.packages", KAFKA_PKG)
        spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def table_exists(spark: SparkSession, path: str) -> bool:
    if S.LAKE_FORMAT == "delta":
        from delta.tables import DeltaTable
        return DeltaTable.isDeltaTable(spark, path)
    return os.path.exists(path) and any(f.endswith(".parquet") for _, _, fs in os.walk(path) for f in fs)


def read_table(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format(S.LAKE_FORMAT).load(path)


def append(df: DataFrame, path: str) -> None:
    df.write.format(S.LAKE_FORMAT).mode("append").option("mergeSchema", "true").save(path)


def overwrite(df: DataFrame, path: str) -> None:
    df.write.format(S.LAKE_FORMAT).mode("overwrite").option("overwriteSchema", "true").save(path)


def upsert_new(spark: SparkSession, df: DataFrame, path: str, key: str) -> None:
    """Insère seulement les lignes dont la clé n'existe pas encore (dédoublonnage Gold)."""
    if not table_exists(spark, path):
        append(df, path)
        return
    if S.LAKE_FORMAT == "delta":
        from delta.tables import DeltaTable
        (DeltaTable.forPath(spark, path).alias("g")
         .merge(df.alias("n"), f"g.{key} = n.{key}")
         .whenNotMatchedInsertAll()
         .execute())
    else:  # mode test : anti-jointure puis ajout
        existing = read_table(spark, path).select(key)
        append(df.join(existing, key, "left_anti"), path)
