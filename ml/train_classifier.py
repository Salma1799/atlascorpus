"""Entraîne le classifieur de langue (darija / msa / autre) avec Spark MLlib et le suit dans MLflow.

- Données : data/raw/lid_train.csv (si téléchargé) + data/seed/lid_seed.csv (toujours)
- Sortie  : lake/models/lang_classifier/v<horodatage>/ + current.txt (modèle en service)
- Promotion : le nouveau modèle remplace l'ancien seulement si son F1 est au moins aussi bon
              (sauf --force).

Usage : python ml/train_classifier.py [--force]
"""
import argparse, json, os, sys, time
from pyspark.ml import PipelineModel
from pyspark.ml.feature import StringIndexer, IndexToString
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.sql import functions as F
from config import settings as S
from spark.common import get_spark
from ml.features import build_pipeline

CURRENT = os.path.join(S.MODEL_DIR, "current.txt")


def current_model():
    if not os.path.exists(CURRENT):
        return None, None
    path = open(CURRENT).read().strip()
    m = os.path.join(path, "metrics.json")
    return path, (json.load(open(m)) if os.path.exists(m) else None)


def load_training(spark):
    paths = [os.path.join(S.DATA_SEED, "lid_seed.csv")]
    raw = os.path.join(S.DATA_RAW, "lid_train.csv")
    if os.path.exists(raw):
        paths.append(raw)
    df = (spark.read.option("header", True).option("multiLine", True).option("escape", '"').csv(paths)
          .where(F.col("text").isNotNull() & F.col("label").isin("darija", "msa", "autre")))
    return df, paths


def main(force: bool):
    spark = get_spark("atlas-train")
    df, paths = load_training(spark)
    print(f"Données : {paths} -> {df.count()} phrases")
    df.groupBy("label").count().show()

    indexer = StringIndexer(inputCol="label", outputCol="label_idx").fit(df)
    data = indexer.transform(df).cache()
    fractions = {float(i): 0.8 for i in range(len(indexer.labels))}
    train = data.sampleBy("label_idx", fractions, seed=42)
    test = data.subtract(train)
    if test.count() == 0:
        test = data

    t0 = time.time()
    fitted = build_pipeline().fit(train)
    model = PipelineModel(stages=fitted.stages + [
        IndexToString(inputCol="prediction", outputCol="langue", labels=indexer.labels)])
    pred = model.transform(test)

    ev = MulticlassClassificationEvaluator(labelCol="label_idx", predictionCol="prediction")
    metrics = {"f1": ev.setMetricName("f1").evaluate(pred),
               "accuracy": ev.setMetricName("accuracy").evaluate(pred),
               "precision": ev.setMetricName("weightedPrecision").evaluate(pred),
               "recall": ev.setMetricName("weightedRecall").evaluate(pred),
               "n_train": train.count(), "n_test": test.count(),
               "train_seconds": round(time.time() - t0, 1)}
    for i, lab in enumerate(indexer.labels):
        for m, key in (("fMeasureByLabel", "f1"), ("precisionByLabel", "precision"), ("recallByLabel", "recall")):
            metrics[f"{key}_{lab}"] = MulticlassClassificationEvaluator(
                labelCol="label_idx", predictionCol="prediction", metricName=m, metricLabel=float(i)).evaluate(pred)
    print(json.dumps(metrics, indent=2))
    pred.groupBy("label", "langue").count().orderBy("label", "langue").show()

    version = time.strftime("v%Y%m%d_%H%M%S")
    path = os.path.join(S.MODEL_DIR, version)
    model.write().overwrite().save(path)
    json.dump({**metrics, "labels": indexer.labels, "version": version}, open(os.path.join(path, "metrics.json"), "w"))

    _, old = current_model()
    promote = force or old is None or metrics["f1"] >= old.get("f1", 0) - 1e-9
    if promote:
        os.makedirs(S.MODEL_DIR, exist_ok=True)
        open(CURRENT, "w").write(path)
    print(f"Modèle {version} {'PROMU en service' if promote else 'NON promu (F1 inférieur à l actuel)'}")

    if S.MLFLOW_TRACKING_URI:
        try:
            import mlflow
            mlflow.set_tracking_uri(S.MLFLOW_TRACKING_URI)
            mlflow.set_experiment(S.MLFLOW_EXPERIMENT)
            with mlflow.start_run(run_name=version):
                mlflow.log_params({"model": "LogisticRegression", "features": "char 2/3-grams TF-IDF + ar_ratio + arabizi + markers",
                                   "regParam": 0.02, "data": ",".join(os.path.basename(p) for p in paths)})
                mlflow.log_metrics({k: v for k, v in metrics.items() if isinstance(v, (int, float))})
                mlflow.set_tags({"promoted": str(promote), "version": version})
                mlflow.log_artifacts(path, artifact_path="model")
            print("Run enregistré dans MLflow.")
        except Exception as e:
            print(f"MLflow indisponible : {e}", file=sys.stderr)
    spark.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--force", action="store_true")
    main(ap.parse_args().force)
