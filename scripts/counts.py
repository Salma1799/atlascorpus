"""Affiche le nombre de lignes de chaque table du lakehouse (utile pour la démo et le rejeu)."""
from config import settings as S
from spark.common import get_spark, read_table, table_exists

spark = get_spark("atlas-counts")
for name, path in [("bronze", S.BRONZE), ("silver", S.SILVER), ("quarantaine", S.QUARANTINE), ("gold", S.GOLD)]:
    n = read_table(spark, path).count() if table_exists(spark, path) else 0
    print(f"{name:12s} {n:>8d}")
spark.stop()
