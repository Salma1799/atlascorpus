"""Couche décisionnelle : cube Spark SQL + KPIs pour le responsable IA / data.

Décisions servies :
  1. Prioriser / abandonner une source  -> kpi_sources (part de Darija, rejets, doublons, recommandation)
  2. Le corpus est-il prêt ?            -> kpi_corpus  (volume Gold vs objectif, diversité)
  3. Faut-il réentraîner ?              -> kpi_corpus  (part de prédictions incertaines) + retrain_signal.json
"""
import json, os
from pyspark.sql import functions as F
from config import settings as S
from spark.common import get_spark, read_table, overwrite, table_exists


def registry(spark):
    try:
        import pandas as pd, psycopg2
        with psycopg2.connect(**S.PG) as c:
            pdf = pd.read_sql("SELECT source_id, nom, type, priorite, statut FROM sources", c)
        return spark.createDataFrame(pdf)
    except Exception as e:
        print(f"[registre] indisponible : {e}")
        return None


def main():
    spark = get_spark("atlas-cube")
    if not table_exists(spark, S.SILVER):
        print("Silver vide : lancez d'abord le streaming."); return
    silver = read_table(spark, S.SILVER).withColumn("jour", F.to_date("collected_at"))
    gold = read_table(spark, S.GOLD) if table_exists(spark, S.GOLD) else silver.limit(0).withColumn("text_hash", F.lit(None))
    quar = (read_table(spark, S.QUARANTINE) if table_exists(spark, S.QUARANTINE)
            else spark.createDataFrame([], "source_id STRING, reject_reason STRING"))
    silver.createOrReplaceTempView("silver"); gold.createOrReplaceTempView("gold"); quar.createOrReplaceTempView("quarantine")

    # 1) Cube multidimensionnel : source x jour x langue x écriture
    cube = spark.sql("""
        SELECT coalesce(source_id, 'TOUTES')             AS source_id,
               coalesce(cast(jour AS STRING), 'TOUS')     AS jour,
               coalesce(langue, 'TOUTES')                 AS langue,
               coalesce(ecriture, 'TOUTES')               AS ecriture,
               count(*)                                   AS nb_docs,
               sum(n_words)                               AS nb_mots,
               round(avg(score_langue), 3)                AS score_moyen,
               sum(CASE WHEN pii_masked THEN 1 ELSE 0 END) AS nb_docs_pii_masquees
        FROM silver
        GROUP BY CUBE(source_id, jour, langue, ecriture)
    """)
    overwrite(cube, S.CUBE)

    # 2) KPIs par source -> décision prioriser / abandonner
    k = spark.sql(f"""
        WITH s AS (
          SELECT source_id, count(*) AS n_silver,
                 sum(CASE WHEN langue = 'darija' AND score_langue >= {S.DARIJA_MIN_SCORE} THEN 1 ELSE 0 END) AS n_darija
          FROM silver GROUP BY source_id),
        q AS (SELECT source_id, count(*) AS n_quarantaine FROM quarantine GROUP BY source_id),
        g AS (SELECT source_id, count(*) AS n_gold, sum(n_words) AS mots_gold FROM gold GROUP BY source_id)
        SELECT s.source_id, s.n_silver, coalesce(q.n_quarantaine, 0) AS n_quarantaine, s.n_darija,
               coalesce(g.n_gold, 0) AS n_gold, coalesce(g.mots_gold, 0) AS mots_gold,
               round(s.n_darija / s.n_silver, 4)                                        AS part_darija,
               round(coalesce(q.n_quarantaine, 0) / (s.n_silver + coalesce(q.n_quarantaine, 0)), 4) AS taux_rejet,
               round(CASE WHEN s.n_darija = 0 THEN 0 ELSE 1 - coalesce(g.n_gold, 0) / s.n_darija END, 4) AS taux_doublons
        FROM s LEFT JOIN q USING (source_id) LEFT JOIN g USING (source_id)
    """)
    k = k.withColumn("recommandation",
        F.when((F.col("n_silver") >= 100) & (F.col("part_darija") < 0.05), "ABANDONNER")
         .when((F.col("taux_rejet") > 0.5), "SURVEILLER (qualité)")
         .when(F.col("part_darija") >= 0.30, "PRIORISER")
         .otherwise("MAINTENIR"))
    reg = registry(spark)
    if reg is not None:
        k = k.join(reg, "source_id", "left")
    overwrite(k, S.KPI_SOURCES)

    # 3) KPIs globaux -> corpus prêt ? réentraîner ?
    g = gold.agg(F.count("*").alias("docs_gold"), F.coalesce(F.sum("n_words"), F.lit(0)).alias("mots_gold"),
                 F.countDistinct("source_id").alias("nb_sources_gold"),
                 F.coalesce(F.avg(F.when(F.col("ecriture") == "latin", 1).otherwise(0)), F.lit(0)).alias("part_arabizi")).first()
    recent = silver.where(F.col("processed_at") >= F.expr("current_timestamp() - INTERVAL 24 HOURS"))
    unc = recent.agg(F.avg(F.when(F.col("score_langue") < 0.6, 1).otherwise(0)).alias("u"),
                     F.count("*").alias("n")).first()
    uncertain = float(unc["u"] or 0)
    kpi = {"docs_gold": g["docs_gold"], "mots_gold": int(g["mots_gold"]), "objectif_mots": S.CORPUS_TARGET_WORDS,
           "pct_objectif": round(100 * g["mots_gold"] / S.CORPUS_TARGET_WORDS, 1),
           "nb_sources_gold": g["nb_sources_gold"], "part_arabizi": round(float(g["part_arabizi"]), 3),
           "part_incertaine_24h": round(uncertain, 3), "docs_24h": unc["n"],
           "seuil_reentrainement": S.RETRAIN_UNCERTAIN_SHARE}
    kpi["corpus_pret"] = kpi["pct_objectif"] >= 100 and kpi["nb_sources_gold"] >= 2
    kpi["reentrainement_conseille"] = unc["n"] >= 50 and uncertain > S.RETRAIN_UNCERTAIN_SHARE
    overwrite(spark.createDataFrame([kpi]), S.KPI_CORPUS)

    # Exports pour le tableau de bord et Airflow
    os.makedirs(S.REPORTS, exist_ok=True)
    k.toPandas().to_csv(os.path.join(S.REPORTS, "kpi_sources.csv"), index=False)
    (spark.sql("SELECT cast(to_date(collected_at) AS STRING) AS jour, count(*) AS docs_gold, sum(n_words) AS mots "
               "FROM gold GROUP BY 1 ORDER BY 1").toPandas()
     .to_csv(os.path.join(S.REPORTS, "gold_par_jour.csv"), index=False))
    cube.where("jour = 'TOUS' AND ecriture = 'TOUTES'").toPandas().to_csv(os.path.join(S.REPORTS, "cube_source_langue.csv"), index=False)
    json.dump(kpi, open(os.path.join(S.REPORTS, "kpi_corpus.json"), "w"), indent=2, default=str)
    json.dump({"retrain": kpi["reentrainement_conseille"], "part_incertaine": uncertain},
              open(os.path.join(S.REPORTS, "retrain_signal.json"), "w"))
    print(json.dumps(kpi, indent=2, default=str))
    k.show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
