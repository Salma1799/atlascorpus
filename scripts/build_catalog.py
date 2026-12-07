"""Catalogue de métadonnées : fusionne la description métier (catalog/catalog.json : propriétaires,
sensibilité RGPD, rôles, lignage) avec les métadonnées techniques lues dans Delta Lake
(schéma, nombre de lignes, dernière version, dernière opération).
Sortie : reports/catalog.html (et reports/catalog.json).
Équivalent léger d'OpenMetadata pour un PC limité ; voir docs/GUIDE_V2.md pour OpenMetadata.
"""
import html, json, os
from config import settings as S
from spark.common import get_spark, table_exists

cat = json.load(open(os.path.join(S.ROOT, "catalog", "catalog.json"), encoding="utf-8"))
spark = get_spark("atlas-catalog")
for t in cat["tables"]:
    path = getattr(S, t["chemin"])
    t["chemin_physique"] = path
    if not table_exists(spark, path):
        t["etat"] = "absente"; continue
    df = spark.read.format(S.LAKE_FORMAT).load(path)
    t["schema"] = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
    t["lignes"] = df.count()
    if S.LAKE_FORMAT == "delta":
        h = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()
        t["version"], t["derniere_operation"], t["mise_a_jour"] = h["version"], h["operation"], str(h["timestamp"])
spark.stop()

os.makedirs(S.REPORTS, exist_ok=True)
json.dump(cat, open(os.path.join(S.REPORTS, "catalog.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=2, default=str)
e = html.escape
rows = ""
for t in cat["tables"]:
    sens = ", ".join(t["colonnes_sensibles"]) or "—"
    schema = "<br>".join(f"<code>{e(n)}</code> {e(ty)}" + (" 🔒" if n in t["colonnes_sensibles"] else "")
                         for n, ty in t.get("schema", []))
    rows += (f"<tr><td><b>{e(t['nom'])}</b><br><small>{e(t['couche'])}</small></td><td>{e(t['description'])}</td>"
             f"<td>{e(t['proprietaire'])}</td><td>{e(t['sensibilite'])}<br><small>colonnes : {e(sens)}</small></td>"
             f"<td>{e(', '.join(t['acces']))}</td><td>{e(t['conservation'])}</td>"
             f"<td>{t.get('lignes', '—')}<br><small>v{t.get('version', '—')} {e(str(t.get('derniere_operation', '')))}</small></td>"
             f"<td><small>{schema}</small></td></tr>")
lineage = "".join(f"<li>{e(a)} → {e(b)}</li>" for a, b in cat["lignage"])
roles = "".join(f"<li><b>{e(k)}</b> : {e(v)}</li>" for k, v in cat["roles"].items())
page = f"""<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8"><title>Catalogue AtlasCorpus</title>
<style>body{{font-family:Helvetica,Arial;margin:24px;color:#222}}h1{{color:#1F4E9C}}table{{border-collapse:collapse;font-size:13px}}
td,th{{border-bottom:1px solid #ddd;padding:6px;vertical-align:top;text-align:left}}th{{background:#1F4E9C;color:#fff}}</style></head>
<body><h1>Catalogue de métadonnées — AtlasCorpus</h1><p>Propriétaire global : {e(cat['proprietaire_global'])}</p>
<table><tr><th>Table</th><th>Description</th><th>Propriétaire</th><th>Sensibilité RGPD</th><th>Accès</th>
<th>Conservation</th><th>Lignes / version</th><th>Schéma (🔒 = sensible)</th></tr>{rows}</table>
<h2>Lignage</h2><ul>{lineage}</ul><h2>Rôles et accès</h2><ul>{roles}</ul></body></html>"""
open(os.path.join(S.REPORTS, "catalog.html"), "w", encoding="utf-8").write(page)
print("Catalogue :", os.path.join(S.REPORTS, "catalog.html"))
