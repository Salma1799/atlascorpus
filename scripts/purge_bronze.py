"""RGPD — limitation de la conservation : supprime du Bronze les données brutes plus anciennes
que BRONZE_RETENTION_DAYS (30 jours par défaut), puis purge physiquement les fichiers (VACUUM).
Lancé chaque jour par le DAG Airflow. Kafka garde ses messages selon sa propre rétention.
"""
from delta.tables import DeltaTable
from config import settings as S
from spark.common import get_spark, table_exists

spark = get_spark("atlas-purge")
for name, path in (("bronze", S.BRONZE), ("bronze_registry", S.BRONZE_REGISTRY)):
    if not table_exists(spark, path):
        continue
    t = DeltaTable.forPath(spark, path)
    cond = f"ingested_at < current_timestamp() - INTERVAL {S.BRONZE_RETENTION_DAYS} DAYS"
    n = t.toDF().where(cond).count()
    if n:
        t.delete(cond)
        t.vacuum(168)          # 7 jours : on garde la possibilité de « time travel » une semaine
    print(f"{name} : {n} ligne(s) de plus de {S.BRONZE_RETENTION_DAYS} jours supprimée(s)")
spark.stop()
