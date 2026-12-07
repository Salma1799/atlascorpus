"""Transformations Silver / Gold (fonctions pures sur DataFrame, testables sans Kafka)."""
import os
from pyspark.sql import DataFrame, functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from config import settings as S

EMAIL_RE = r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"
PHONE_RE = r"(\+212|00212|0)[\s.-]?[5-7](?:[\s.-]?\d){8}"
CIN_RE = r"\b[A-Z]{1,2}\d{5,6}\b"

MESSAGE_SCHEMA = "doc_id STRING, source_id STRING, url STRING, text STRING, collected_at STRING"
AVRO_SCHEMA_JSON = None   # chargé à la demande depuis ingestion/avro_wire.py
PARSED_COLS = ["doc_id", "source_id", "url", "text", "collected_at", "kafka_offset", "kafka_ts", "topic"]


def _doc_id(url_col, text_col):
    return F.substring(F.sha2(F.concat_ws("|", url_col, F.substring(text_col, 1, 200)), 256), 1, 16)


def parse_bronze(bronze: DataFrame) -> DataFrame:
    """Bronze garde les messages tels que reçus ; on les décode ici selon leur topic d'origine :
    - raw.web : producteur (Avro Confluent si Schema Registry, sinon JSON)
    - raw.rss : un <item> RSS (XML) publié par NiFi, clé Kafka = source_id
    - raw.wet : un enregistrement WARC du fichier WET Common Crawl publié par NiFi
    """
    cols = bronze.columns
    topic = F.col("topic") if "topic" in cols else F.lit("raw.web")
    df = bronze.withColumn("topic", topic)
    if "value_bin" not in cols:
        df = df.withColumn("value_bin", F.lit(None).cast("binary"))
    is_avro = F.col("value_bin").isNotNull() & (F.substring("value_bin", 1, 1) == F.unhex(F.lit("00")))

    # 1) Producteur, JSON
    web = df.where((F.col("topic") == "raw.web") & ~is_avro)
    parts = [web.select(F.from_json("value", MESSAGE_SCHEMA).alias("m"), "kafka_offset", "kafka_ts", "topic")
                .select("m.*", "kafka_offset", "kafka_ts", "topic")]

    # 2) Producteur, Avro (Schema Registry) : on retire les 5 octets d'en-tête Confluent
    avro_rows = df.where((F.col("topic") == "raw.web") & is_avro)
    if avro_rows.limit(1).count() > 0:
        import json
        from pyspark.sql.avro.functions import from_avro
        from ingestion.avro_wire import RAW_WEB_SCHEMA
        payload = F.expr("substring(value_bin, 6, length(value_bin) - 5)")
        parts.append(avro_rows.select(from_avro(payload, json.dumps(RAW_WEB_SCHEMA), {"mode": "PERMISSIVE"}).alias("m"),
                                      "kafka_offset", "kafka_ts", "topic")
                     .select("m.*", "kafka_offset", "kafka_ts", "topic"))

    # 3) NiFi : items RSS (XML)
    def tag(name):
        return F.trim(F.regexp_extract("value", rf"(?s)<{name}[^>]*>\s*(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?\s*</{name}>", 1))
    rss = df.where((F.col("topic") == "raw.rss") & F.col("value").contains("<item"))
    rss = (rss.withColumn("url", tag("link"))
              .withColumn("text", F.concat_ws(". ", tag("title"), tag("description")))
              .withColumn("source_id", F.coalesce(F.col("key"), F.lit("rss")))
              .withColumn("doc_id", _doc_id(F.col("url"), F.col("text")))
              .withColumn("collected_at", F.col("kafka_ts").cast("string")))
    parts.append(rss.select(*PARSED_COLS))

    # 4) NiFi : enregistrements WARC « conversion » des fichiers WET (texte extrait des pages web)
    wet = df.where((F.col("topic") == "raw.wet") & F.col("value").contains("WARC-Type: conversion"))
    wet = (wet.withColumn("url", F.regexp_extract("value", r"WARC-Target-URI:\s*(\S+)", 1))
              .withColumn("text", F.regexp_extract("value", r"(?s)\r?\n\r?\n(.*)$", 1))
              .withColumn("source_id", F.coalesce(F.col("key"), F.lit("commoncrawl_wet")))
              .withColumn("doc_id", _doc_id(F.col("url"), F.col("text")))
              .withColumn("collected_at", F.col("kafka_ts").cast("string")))
    parts.append(wet.select(*PARSED_COLS))

    out = parts[0].select(*PARSED_COLS)
    for p in parts[1:]:
        out = out.unionByName(p.select(*PARSED_COLS))
    return out.withColumn("collected_at", F.coalesce(F.to_timestamp("collected_at"), F.col("kafka_ts")))


def clean_and_mask(df: DataFrame) -> DataFrame:
    """Nettoyage + masquage des données personnelles (RGPD)."""
    t = F.col("text")
    t = F.regexp_replace(t, r"<[^>]+>", " ")                      # balises HTML résiduelles
    t = F.regexp_replace(t, r"https?://\S+", " ")                  # liens
    masked = F.regexp_replace(F.regexp_replace(F.regexp_replace(t, EMAIL_RE, "[EMAIL]"), PHONE_RE, "[TEL]"), CIN_RE, "[CIN]")
    masked = F.trim(F.regexp_replace(masked, r"\s+", " "))
    return (df.withColumn("raw_len", F.length("text"))
              .withColumn("text", masked)
              .withColumn("pii_masked", F.col("text").rlike(r"\[(EMAIL|TEL|CIN)\]"))
              .withColumn("n_words", F.size(F.split("text", r"\s+")))
              .withColumn("ecriture", F.when(F.length(F.regexp_replace("text", r"[^\x{0600}-\x{06FF}]", "")) >
                                             F.length(F.regexp_replace(F.lower("text"), "[^a-z]", "")), "arabe")
                                       .otherwise("latin")))


def apply_rules(df: DataFrame) -> DataFrame:
    """Règles de qualité ligne par ligne -> colonne reject_reason (null si la ligne est valide)."""
    return df.withColumn("reject_reason",
        F.when(F.col("doc_id").isNull() | F.col("source_id").isNull(), "identifiant_manquant")
         .when(F.col("text").isNull() | (F.length("text") < S.MIN_TEXT_LENGTH), "texte_trop_court")
         .when(F.col("url").isNull(), "url_manquante")
         .when(F.col("text").rlike(EMAIL_RE), "pii_non_masque"))


_MODEL_CACHE = {"path": None, "model": None}


def load_current_model():
    pointer = os.path.join(S.MODEL_DIR, "current.txt")
    if not os.path.exists(pointer):
        return None, None
    path = open(pointer).read().strip()
    if _MODEL_CACHE["path"] != path:                      # rechargement à chaud après réentraînement
        _MODEL_CACHE.update(path=path, model=PipelineModel.load(path))
        print(f"[classifieur] modèle chargé : {path}")
    return _MODEL_CACHE["model"], os.path.basename(path)


def classify(df: DataFrame) -> DataFrame:
    model, version = load_current_model()
    if model is None:   # secours : règle simple si aucun modèle n'est entraîné
        markers = r"(واش|بغيت|كاين|ديال|دابا|شنو|بزاف|غادي|wach|bghit|kayn|dial|daba|bzaf|[a-z][379])"
        return (df.withColumn("langue", F.when(F.lower("text").rlike(markers), "darija")
                                         .when(F.col("ecriture") == "arabe", "msa").otherwise("autre"))
                  .withColumn("score_langue", F.lit(0.5)).withColumn("model_version", F.lit("regles")))
    out = model.transform(df)
    return (out.withColumn("score_langue", F.array_max(vector_to_array("probability")))
               .withColumn("model_version", F.lit(version))
               .select(*df.columns, "langue", "score_langue", "model_version"))


SILVER_COLS = ["doc_id", "source_id", "url", "text", "collected_at", "kafka_offset", "n_words", "raw_len",
               "pii_masked", "ecriture", "langue", "score_langue", "model_version", "processed_at"]
def quality_bucket():
    """Niveau de qualité (dimension du cube) d'après la confiance du classifieur."""
    return (F.when(F.col("score_langue") >= 0.8, "haute")
             .when(F.col("score_langue") >= 0.6, "moyenne").otherwise("basse"))


def to_gold(silver: DataFrame) -> DataFrame:
    """Gold = Darija sûre, une seule fois par texte (empreinte du texte normalisé)."""
    norm = F.regexp_replace(F.lower("text"), r"[^\p{L}\p{N}]+", " ")
    return (silver.where((F.col("langue") == "darija") & (F.col("score_langue") >= S.DARIJA_MIN_SCORE))
                  .withColumn("text_hash", F.sha2(F.trim(norm), 256))
                  .dropDuplicates(["text_hash"])
                  .select("text_hash", "doc_id", "source_id", "url", "text", "ecriture", "n_words",
                          "score_langue", "model_version", "collected_at", "processed_at"))
