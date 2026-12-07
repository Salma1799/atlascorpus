"""Télécharge des fichiers WET Common Crawl (texte brut de pages web) dans data/wet/,
où NiFi les récupère (GetFile) pour les publier dans Kafka (topic raw.wet).

Un fichier WET fait environ 60 à 100 Mo compressé (dizaines de milliers de pages).
Usage : docker compose exec spark-app python scripts/download_wet.py --crawl CC-MAIN-2024-51 --files 1
"""
import argparse, gzip, io, os, urllib.request
from config import settings as S

BASE = "https://data.commoncrawl.org/"
ap = argparse.ArgumentParser()
ap.add_argument("--crawl", default="CC-MAIN-2024-51")
ap.add_argument("--files", type=int, default=1)
ap.add_argument("--offset", type=int, default=0, help="commencer au n-ième fichier de la liste")
a = ap.parse_args()

out_dir = os.path.join(S.ROOT, "data", "wet")
os.makedirs(out_dir, exist_ok=True)
with urllib.request.urlopen(f"{BASE}crawl-data/{a.crawl}/wet.paths.gz", timeout=60) as r:
    paths = gzip.decompress(r.read()).decode().split()
print(f"{len(paths)} fichiers WET dans {a.crawl}")
for p in paths[a.offset:a.offset + a.files]:
    dest = os.path.join(out_dir, os.path.basename(p))
    tmp = dest + ".part"                       # NiFi ne prend que les fichiers terminés (*.warc.wet.gz)
    print(f"Téléchargement {p} ...")
    urllib.request.urlretrieve(BASE + p, tmp)
    os.replace(tmp, dest)
    print(f"-> {dest} ({os.path.getsize(dest) / 1e6:.0f} Mo)")
