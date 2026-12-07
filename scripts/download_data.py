"""Télécharge les données réelles (Hugging Face) dans data/raw/.

- data/raw/lid_train.csv      : phrases étiquetées (darija / msa / autre) pour le classifieur
- data/raw/fineweb_ary.jsonl  : documents web bruts FineWeb-2 (ary_Arab) pour le streaming

En cas d'échec (pas d'internet, nom de colonne différent...), le pipeline
fonctionne quand même avec l'échantillon intégré data/seed/lid_seed.csv.

Usage : docker compose run --rm spark-app python scripts/download_data.py --lid 20000 --docs 5000
"""
import argparse, csv, json, os, sys
from config import settings as S

TEXT_COLS = ["text", "sentence", "content", "sent"]
LABEL_COLS = ["label", "language", "lang", "dialect", "labels"]


def map_label(raw: str) -> str:
    r = str(raw).lower()
    if any(k in r for k in ("ary", "darija", "moroc", "maroc")):
        return "darija"
    if any(k in r for k in ("arb", "msa", "standard", "fusha")) or r in ("ar", "arabic"):
        return "msa"
    return "autre"


def download_lid(n: int) -> None:
    from datasets import load_dataset
    ds = load_dataset("atlasia/lid-dataset-base", split="train", streaming=True)
    first = next(iter(ds))
    tcol = next(c for c in TEXT_COLS if c in first)
    lcol = next(c for c in LABEL_COLS if c in first)
    names = None
    feat = getattr(ds, "features", None)
    if feat and lcol in feat and hasattr(feat[lcol], "int2str"):
        names = feat[lcol]
    print(f"lid-dataset-base : colonne texte={tcol}, colonne label={lcol}, exemple label={first[lcol]!r}")
    # Le jeu est binaire (darija / other) : on équilibre ces deux classes.
    # La classe msa du classifieur vient du seed intégré.
    per_class = n // 2
    counts = {"darija": 0, "msa": 0, "autre": 0}
    max_scan = max(50 * n, 100000)          # sécurité : ne jamais lire tout le jeu (820 Mo)
    out = os.path.join(S.DATA_RAW, "lid_train.csv")
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["text", "label"])
        for i, row in enumerate(ds):
            if i >= max_scan:
                break
            raw = row[lcol]
            raw = names.int2str(raw) if names is not None and isinstance(raw, int) else raw
            lab = map_label(raw)
            if counts[lab] >= per_class or not row[tcol]:
                continue
            w.writerow([str(row[tcol]).replace("\n", " "), lab])
            counts[lab] += 1
            if counts["darija"] >= per_class and counts["autre"] >= per_class:
                break
    print(f"-> {out} {counts}")
    if counts["darija"] == 0 or counts["autre"] == 0:
        print("ATTENTION : classe darija ou autre vide, vérifiez map_label().")


def download_fineweb(n: int) -> None:
    from datasets import load_dataset
    ds = load_dataset("HuggingFaceFW/fineweb-2", name="ary_Arab", split="train", streaming=True)
    out = os.path.join(S.DATA_RAW, "fineweb_ary.jsonl")
    with open(out, "w", encoding="utf-8") as f:
        for i, row in enumerate(ds):
            if i >= n:
                break
            f.write(json.dumps({"id": row.get("id", str(i)), "url": row.get("url"),
                                "text": row["text"], "date": row.get("date")}, ensure_ascii=False) + "\n")
    print(f"-> {out} ({n} documents)")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--lid", type=int, default=20000)
    ap.add_argument("--docs", type=int, default=5000)
    a = ap.parse_args()
    os.makedirs(S.DATA_RAW, exist_ok=True)
    ok = True
    for fn, n in ((download_lid, a.lid), (download_fineweb, a.docs)):
        if n <= 0:          # --docs 0 : on garde le fichier déjà téléchargé
            continue
        try:
            fn(n)
        except Exception as e:  # le pipeline reste utilisable avec le seed
            ok = False
            print(f"Échec de {fn.__name__} : {e}", file=sys.stderr)
    print("Terminé." if ok else "Terminé avec des erreurs : le seed intégré sera utilisé en secours.")
