"""Test de bout en bout SANS Kafka ni Docker : entraîne le modèle, traite 2 micro-lots simulés,
construit le cube et le tableau de bord. Usage : LAKE_FORMAT=parquet python tests/smoke_test.py"""
import json, os, shutil, subprocess, sys
from config import settings as S

shutil.rmtree(S.LAKE, ignore_errors=True); shutil.rmtree(S.REPORTS, ignore_errors=True)
os.makedirs(S.LAKE); os.makedirs(S.REPORTS)
for script in ["ml/train_classifier.py"]:
    subprocess.run([sys.executable, script], check=True)

from ingestion.producer import seed_docs, to_message
from spark.common import get_spark
from spark.stream_pipeline import process_batch
from datetime import datetime

spark = get_spark("smoke")
gen = seed_docs()
for b in range(2):
    msgs = [to_message(next(gen)) for _ in range(300)]
    rows = [(m["source_id"], json.dumps(m, ensure_ascii=False), "raw.web", 0, b * 300 + i, datetime.now(), datetime.now())
            for i, m in enumerate(msgs)]
    df = spark.createDataFrame(rows, "key STRING, value STRING, topic STRING, partition INT, kafka_offset LONG, kafka_ts TIMESTAMP, ingested_at TIMESTAMP")
    process_batch(df, b)
spark.stop()
subprocess.run([sys.executable, "spark/build_cube.py"], check=True)
subprocess.run([sys.executable, "dashboards/make_report.py"], check=True)
print("SMOKE TEST OK")
