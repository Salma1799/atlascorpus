"""Droit à l'effacement (RGPD) : supprime un document de toutes les couches puis purge les fichiers.

Usage : python scripts/rgpd_delete.py --url "seed://doc/12"      (ou --doc-id <id>)
Note  : Kafka garde le message brut (rétention infinie). En production on utiliserait un topic
        compacté avec tombstone, ou une durée de rétention limitée : à citer dans le rapport.
"""
import argparse
from delta.tables import DeltaTable
from config import settings as S
from spark.common import get_spark, table_exists

ap = argparse.ArgumentParser()
g = ap.add_mutually_exclusive_group(required=True)
g.add_argument("--url"); g.add_argument("--doc-id")
a = ap.parse_args()

spark = get_spark("atlas-rgpd")
for name, path in [("silver", S.SILVER), ("quarantaine", S.QUARANTINE), ("gold", S.GOLD)]:
    if not table_exists(spark, path):
        continue
    t = DeltaTable.forPath(spark, path)
    cond = f"url = '{a.url}'" if a.url else f"doc_id = '{a.doc_id}'"
    before = t.toDF().where(cond).count()
    t.delete(cond)
    t.vacuum(0)          # supprime physiquement les anciens fichiers (démo : rétention 0 h)
    print(f"{name:12s} {before} ligne(s) effacée(s) et purgée(s)")
if table_exists(spark, S.BRONZE):
    t = DeltaTable.forPath(spark, S.BRONZE)
    key = "url" if a.url else "doc_id"
    val = a.url or a.doc_id
    t.delete(f"get_json_object(value, '$.{key}') = '{val}'"); t.vacuum(0)
    print("bronze       effacé et purgé")
spark.stop()
