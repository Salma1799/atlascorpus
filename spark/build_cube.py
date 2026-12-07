"""Couche Gold décisionnelle : cube Spark SQL, features ML, indicateurs de décision.

Indicateurs de la fiche de proposition -> décision visée :
  1. Rendement Darija par source (% de textes gardés)      -> prioriser ou abandonner une source
  2. Taux de doublons par source                           -> écarter les sources qui recopient
  3. Volume utile par jour et cumulé (+ date projetée)     -> estimer quand le corpus sera suffisant
  4. Précision du filtre (échantillon vérifié à la main)   -> valider le corpus avant l'entraînement
  5. Dérive des textes entrants (part d'arabizi, longueur) -> déclencher le réentraînement

Sorties : tables Delta Gold + copie dans PostgreSQL (schéma « analytics ») lue par Superset.
"""
import json, os
from datetime import date, timedelta
from pyspark.sql import functions as F
from config import settings as S
from spark.common import get_spark, read_table, overwrite, table_exists
from spark.transforms import quality_bucket
from ml.features import FEATURES_SQL


def registry(spark):
    try:
        import pandas as pd, psycopg2
        with psycopg2.connect(**S.PG) as c, c.cursor() as cur:
            cur.execute("SELECT source_id, nom, type, priorite, statut FROM sources")
            rows = cur.fetchall()
        return spark.createDataFrame(pd.DataFrame(rows, columns=["source_id", "nom", "type", "priorite", "statut"]))
    except Exception as e:
        print(f"[registre] indisponible : {e}")
        return None


def manual_precision():
    """Précision du filtre mesurée sur l'échantillon annoté à la main (scripts/export_annotation.py)."""
    if not os.path.exists(S.ANNOTATION_FILE):
        return None, 0
    import pandas as pd
    a = pd.read_csv(S.ANNOTATION_FILE)
    a = a[a["est_darija"].astype(str).str.strip().isin(["0", "1"])]
    if a.empty:
        return None, 0
    return round(float(a["est_darija"].astype(int).mean()), 3), int(len(a))


def to_postgres(pdf, table):
    """Copie une table Gold dans PostgreSQL (schéma analytics) pour Superset."""
    try:
        import psycopg2
        from psycopg2.extras import execute_values
        pdf = pdf.astype(object).where(pdf.notna(), None)
        cols = list(pdf.columns)
        with psycopg2.connect(**S.PG) as c, c.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {S.ANALYTICS_SCHEMA}")
            cur.execute(f"DROP TABLE IF EXISTS {S.ANALYTICS_SCHEMA}.{table}")
            cur.execute(f"CREATE TABLE {S.ANALYTICS_SCHEMA}.{table} (" +
                        ", ".join(f'"{c}" TEXT' for c in cols) + ")")
            execute_values(cur, f"INSERT INTO {S.ANALYTICS_SCHEMA}.{table} VALUES %s",
                           [tuple(None if v is None else str(v) for v in r) for r in pdf.itertuples(index=False)])
            # colonnes numériques converties pour Superset
            for col in cols:
                cur.execute(f"""DO $$ BEGIN
                    ALTER TABLE {S.ANALYTICS_SCHEMA}.{table} ALTER COLUMN "{col}" TYPE DOUBLE PRECISION
                    USING NULLIF("{col}", '')::double precision;
                    EXCEPTION WHEN others THEN NULL; END $$;""")
        print(f"[superset] {S.ANALYTICS_SCHEMA}.{table} : {len(pdf)} lignes")
    except Exception as e:
        print(f"[superset] copie PostgreSQL impossible pour {table} : {e}")


def main():
    spark = get_spark("atlas-cube")
    if not table_exists(spark, S.SILVER):
        print("Silver vide : lancez d'abord le streaming."); return
    reg = registry(spark)
    silver = (read_table(spark, S.SILVER).withColumn("jour", F.to_date("collected_at"))
              .withColumn("qualite", quality_bucket()))
    if reg is not None:
        silver = silver.join(reg.select("source_id", "statut"), "source_id", "left")
    else:
        silver = silver.withColumn("statut", F.lit("inconnu"))
    gold = (read_table(spark, S.GOLD) if table_exists(spark, S.GOLD)
            else silver.limit(0).withColumn("text_hash", F.lit(None).cast("string")))
    quar = (read_table(spark, S.QUARANTINE) if table_exists(spark, S.QUARANTINE)
            else spark.createDataFrame([], "source_id STRING, reject_reason STRING"))
    silver.createOrReplaceTempView("silver"); gold.createOrReplaceTempView("gold"); quar.createOrReplaceTempView("quarantine")

    # 1) Cube : documents x source x date x langue x écriture x qualité x statut (fiche)
    cube = spark.sql("""
        SELECT coalesce(source_id, 'TOUTES') AS source_id, coalesce(cast(jour AS STRING), 'TOUS') AS jour,
               coalesce(langue, 'TOUTES') AS langue, coalesce(ecriture, 'TOUTES') AS ecriture,
               coalesce(qualite, 'TOUTES') AS qualite, coalesce(statut, 'TOUS') AS statut,
               count(*) AS nb_docs, sum(n_words) AS nb_mots, round(avg(score_langue), 3) AS score_moyen,
               sum(CASE WHEN pii_masked THEN 1 ELSE 0 END) AS nb_docs_pii_masquees
        FROM silver
        GROUP BY CUBE(source_id, jour, langue, ecriture, qualite, statut)
    """)
    overwrite(cube, S.CUBE)

    # 2) Features ML (Gold) : variables du classifieur, réutilisables pour l'entraînement
    from pyspark.ml.feature import SQLTransformer
    feats = (SQLTransformer(statement=FEATURES_SQL).transform(read_table(spark, S.SILVER))
             .select("doc_id", "source_id", "langue", "score_langue", "n_words", "ar_ratio", "latin_ratio",
                     "arabizi_digits", "darija_markers", "log_len", "processed_at"))
    overwrite(feats, S.FEATURES)

    # 3) KPIs par source -> prioriser / abandonner, écarter les sources qui recopient
    k = spark.sql(f"""
        WITH s AS (SELECT source_id, count(*) AS n_silver,
                   sum(CASE WHEN langue = 'darija' AND score_langue >= {S.DARIJA_MIN_SCORE} THEN 1 ELSE 0 END) AS n_darija
                   FROM silver GROUP BY source_id),
        q AS (SELECT source_id, count(*) AS n_quarantaine FROM quarantine GROUP BY source_id),
        g AS (SELECT source_id, count(*) AS n_gold, sum(n_words) AS mots_gold FROM gold GROUP BY source_id)
        SELECT s.source_id, s.n_silver, coalesce(q.n_quarantaine, 0) AS n_quarantaine, s.n_darija,
               coalesce(g.n_gold, 0) AS n_gold, coalesce(g.mots_gold, 0) AS mots_gold,
               round(s.n_darija / s.n_silver, 4) AS part_darija,
               round(coalesce(q.n_quarantaine, 0) / (s.n_silver + coalesce(q.n_quarantaine, 0)), 4) AS taux_rejet,
               round(CASE WHEN s.n_darija = 0 THEN 0 ELSE 1 - coalesce(g.n_gold, 0) / s.n_darija END, 4) AS taux_doublons
        FROM s LEFT JOIN q USING (source_id) LEFT JOIN g USING (source_id)
    """)
    k = k.withColumn("recommandation",
        F.when((F.col("n_silver") >= 100) & (F.col("part_darija") < 0.05), "ABANDONNER")
         .when(F.col("taux_doublons") > 0.5, "ÉCARTER (recopie)")
         .when(F.col("taux_rejet") > 0.5, "SURVEILLER (qualité)")
         .when(F.col("part_darija") >= 0.30, "PRIORISER").otherwise("MAINTENIR"))
    if reg is not None:
        k = k.join(reg, "source_id", "left")
    overwrite(k, S.KPI_SOURCES)

    # 4) Volume utile par jour et cumulé + date projetée d'atteinte de l'objectif
    daily = spark.sql("SELECT cast(to_date(collected_at) AS STRING) AS jour, count(*) AS docs_gold, "
                      "sum(n_words) AS mots FROM gold GROUP BY 1 ORDER BY 1").toPandas()
    daily["mots_cumules"] = daily["mots"].cumsum() if len(daily) else []
    total_words = int(daily["mots"].sum()) if len(daily) else 0
    rate = float(daily["mots"].tail(7).mean()) if len(daily) else 0.0
    remaining = max(S.CORPUS_TARGET_WORDS - total_words, 0)
    projected = (date.today() if remaining == 0 else
                 (date.today() + timedelta(days=int(remaining / rate) + 1)) if rate > 0 else None)

    # 5) Dérive : textes des dernières 24 h comparés à la référence (tout l'historique)
    recent = silver.where(F.col("processed_at") >= F.expr("current_timestamp() - INTERVAL 24 HOURS"))
    def profile(df):
        r = df.agg(F.avg(F.when(F.col("ecriture") == "latin", 1).otherwise(0)).alias("arabizi"),
                   F.avg("n_words").alias("longueur"),
                   F.avg(F.when(F.col("score_langue") < 0.6, 1).otherwise(0)).alias("incertain"),
                   F.count("*").alias("n")).first()
        return {k_: (float(r[k_]) if r[k_] is not None else 0.0) for k_ in ("arabizi", "longueur", "incertain", "n")}
    ref, cur = profile(silver), profile(recent)
    def rel(a, b):
        return abs(a - b) / b if b else 0.0
    drift = {"part_arabizi_ref": round(ref["arabizi"], 3), "part_arabizi_24h": round(cur["arabizi"], 3),
             "longueur_ref": round(ref["longueur"], 1), "longueur_24h": round(cur["longueur"], 1),
             "ecart_arabizi": round(rel(cur["arabizi"], ref["arabizi"]), 3),
             "ecart_longueur": round(rel(cur["longueur"], ref["longueur"]), 3),
             "part_incertaine_24h": round(cur["incertain"], 3), "docs_24h": int(cur["n"])}
    drift_detected = cur["n"] >= 50 and (drift["ecart_arabizi"] > S.DRIFT_THRESHOLD
                                         or drift["ecart_longueur"] > S.DRIFT_THRESHOLD
                                         or cur["incertain"] > S.RETRAIN_UNCERTAIN_SHARE)
    overwrite(spark.createDataFrame([drift]), S.DRIFT)

    prec, n_annot = manual_precision()
    g = gold.agg(F.count("*").alias("docs_gold"), F.countDistinct("source_id").alias("nb_sources_gold")).first()
    kpi = {"docs_gold": g["docs_gold"], "mots_gold": total_words, "objectif_mots": S.CORPUS_TARGET_WORDS,
           "pct_objectif": round(100 * total_words / S.CORPUS_TARGET_WORDS, 1),
           "nb_sources_gold": g["nb_sources_gold"], "rythme_mots_jour": round(rate),
           "date_objectif_projetee": str(projected) if projected else None,
           "precision_filtre_manuelle": prec, "n_echantillon_annote": n_annot,
           "part_arabizi": drift["part_arabizi_ref"], "part_incertaine_24h": drift["part_incertaine_24h"],
           "docs_24h": drift["docs_24h"], "seuil_reentrainement": S.RETRAIN_UNCERTAIN_SHARE,
           "derive_detectee": bool(drift_detected)}
    # Prêt : objectif atteint, au moins 2 sources, et précision vérifiée >= 90 % si un échantillon existe
    kpi["corpus_pret"] = (kpi["pct_objectif"] >= 100 and kpi["nb_sources_gold"] >= 2
                          and (prec is None or prec >= 0.9))
    kpi["reentrainement_conseille"] = bool(drift_detected)
    overwrite(spark.createDataFrame([{k_: (str(v) if v is not None else "") for k_, v in kpi.items()}]), S.KPI_CORPUS)

    # Exports : tableau de bord HTML, Airflow, Superset
    os.makedirs(S.REPORTS, exist_ok=True)
    kp = k.toPandas()
    kp.to_csv(os.path.join(S.REPORTS, "kpi_sources.csv"), index=False)
    daily.to_csv(os.path.join(S.REPORTS, "gold_par_jour.csv"), index=False)
    cube_small = cube.where("jour = 'TOUS' AND ecriture = 'TOUTES' AND qualite = 'TOUTES' AND statut = 'TOUS'").toPandas()
    cube_small.to_csv(os.path.join(S.REPORTS, "cube_source_langue.csv"), index=False)
    json.dump(kpi, open(os.path.join(S.REPORTS, "kpi_corpus.json"), "w"), indent=2, default=str)
    json.dump({"retrain": kpi["reentrainement_conseille"], **drift},
              open(os.path.join(S.REPORTS, "retrain_signal.json"), "w"), indent=2)

    import pandas as pd
    to_postgres(kp, "kpi_sources")
    to_postgres(daily, "volume_par_jour")
    to_postgres(cube.where("jour <> 'TOUS'").toPandas(), "cube_corpus")
    to_postgres(pd.DataFrame([kpi]), "kpi_corpus")
    to_postgres(pd.DataFrame([drift]), "derive")
    if os.path.exists(S.ANNOTATION_FILE):
        to_postgres(pd.read_csv(S.ANNOTATION_FILE), "echantillon_annote")

    print(json.dumps(kpi, indent=2, default=str))
    k.show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
