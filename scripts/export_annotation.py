"""Indicateur « précision du filtre » (fiche) : exporte un échantillon aléatoire de documents Gold
à vérifier à la main. Remplir la colonne est_darija (1 = vraie Darija, 0 = erreur du filtre),
enregistrer sous data/annotation/echantillon_annote.csv, puis relancer spark/build_cube.py.

Usage : python scripts/export_annotation.py --n 100
"""
import argparse, os
from pyspark.sql import functions as F
from config import settings as S
from spark.common import get_spark, read_table

ap = argparse.ArgumentParser(); ap.add_argument("--n", type=int, default=100)
n = ap.parse_args().n
spark = get_spark("atlas-annotation")
gold = read_table(spark, S.GOLD)
sample = (gold.orderBy(F.rand(42)).limit(n)
          .select("doc_id", "source_id", "ecriture", F.round("score_langue", 3).alias("score"),
                  F.substring("text", 1, 300).alias("extrait"))
          .withColumn("est_darija", F.lit("")).toPandas())
os.makedirs(os.path.dirname(S.ANNOTATION_FILE), exist_ok=True)
out = os.path.join(os.path.dirname(S.ANNOTATION_FILE), "echantillon_a_annoter.csv")
sample.to_csv(out, index=False, encoding="utf-8-sig")      # utf-8-sig : s'ouvre bien dans Excel
print(f"{len(sample)} documents exportés -> {out}")
print("Remplir est_darija (1/0), puis enregistrer sous", S.ANNOTATION_FILE)
spark.stop()
