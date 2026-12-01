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


def parse_bronze(bronze: DataFrame) -> DataFrame:
    return (bronze.select(F.from_json("value", MESSAGE_SCHEMA).alias("m"), "kafka_offset", "kafka_ts")
            .select("m.*", "kafka_offset", "kafka_ts")
            .withColumn("collected_at", F.to_timestamp("collected_at")))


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


def to_gold(silver: DataFrame) -> DataFrame:
    """Gold = Darija sûre, une seule fois par texte (empreinte du texte normalisé)."""
    norm = F.regexp_replace(F.lower("text"), r"[^\p{L}\p{N}]+", " ")
    return (silver.where((F.col("langue") == "darija") & (F.col("score_langue") >= S.DARIJA_MIN_SCORE))
                  .withColumn("text_hash", F.sha2(F.trim(norm), 256))
                  .dropDuplicates(["text_hash"])
                  .select("text_hash", "doc_id", "source_id", "url", "text", "ecriture", "n_words",
                          "score_langue", "model_version", "collected_at", "processed_at"))
