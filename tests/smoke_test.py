"""Test de bout en bout SANS Kafka ni Docker : entraîne le modèle, traite des micro-lots simulés
(messages JSON du producteur, items RSS et enregistrements WET de NiFi), construit le cube, les KPIs,
le catalogue et le tableau de bord. Usage : LAKE_FORMAT=parquet python tests/smoke_test.py"""
import json, os, shutil, subprocess, sys
from datetime import datetime
from config import settings as S

shutil.rmtree(S.LAKE, ignore_errors=True); shutil.rmtree(S.REPORTS, ignore_errors=True)
os.makedirs(S.LAKE); os.makedirs(S.REPORTS)
subprocess.run([sys.executable, "ml/train_classifier.py"], check=True)

from ingestion.producer import seed_docs, to_message
from spark.common import get_spark
from spark.stream_pipeline import process_batch

RSS_ITEM = ("<item><title><![CDATA[واش كاين شي جديد اليوم فالبلاد؟]]></title><link>https://exemple.ma/a{i}</link>"
            "<description><![CDATA[بغيت نعرف شنو وقع دابا فالمدينة، راه الناس كيهضرو بزاف على هاد الموضوع]]></description></item>")
WET = ("WARC/1.0\r\nWARC-Type: conversion\r\nWARC-Target-URI: https://site.ma/p{i}\r\nContent-Length: 200\r\n\r\n"
       "Le gouvernement a annoncé de nouvelles mesures pour soutenir l'économie nationale cette semaine {i}.")
spark = get_spark("smoke")
gen = seed_docs()
schema = "key STRING, value STRING, topic STRING, partition INT, kafka_offset LONG, kafka_ts TIMESTAMP, ingested_at TIMESTAMP"
for b in range(2):
    now = datetime.now()
    rows = [(m["source_id"], json.dumps(m, ensure_ascii=False), "raw.web", 0, b * 1000 + i, now, now)
            for i, m in enumerate(to_message(next(gen)) for _ in range(300))]
    rows += [("rss_hespress", RSS_ITEM.format(i=b * 10 + i), "raw.rss", 0, i, now, now) for i in range(10)]
    rows += [("commoncrawl_wet", WET.format(i=b * 10 + i), "raw.wet", 0, i, now, now) for i in range(10)]
    rows += [(m["source_id"], json.dumps(m, ensure_ascii=False), "raw.web", 0, 999, now, now)
             for m in [to_message({"source_id": "seed", "url": "seed://dup", "text": "واش نتا بخير اليوم؟ كاين شي جديد؟ " * 3})] * 2]
    process_batch(spark.createDataFrame(rows, schema), b)
spark.stop()
for script in ["spark/build_cube.py", "dashboards/make_report.py"]:
    subprocess.run([sys.executable, script], check=True)
print("SMOKE TEST OK")
