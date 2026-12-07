"""Attend la fin du rejeu Kappa : quand le nombre de lignes Silver ne bouge plus pendant 60 s."""
import time
from config import settings as S
from spark.common import get_spark, read_table, table_exists

spark = get_spark("atlas-wait-replay")
last, stable_since, t0 = -1, None, time.time()
while True:
    n = read_table(spark, S.SILVER).count() if table_exists(spark, S.SILVER) else 0
    print(f"  {int(time.time() - t0):4d} s : silver = {n}")
    if n == last and n > 0:
        stable_since = stable_since or time.time()
        if time.time() - stable_since >= 60:
            break
    else:
        stable_since = None
    last = n
    time.sleep(20)
for name, path in [("bronze", S.BRONZE), ("silver", S.SILVER), ("quarantaine", S.QUARANTINE), ("gold", S.GOLD)]:
    print(f"{name:12s} {read_table(spark, path).count() if table_exists(spark, path) else 0:>8d}")
spark.stop()
