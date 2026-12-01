"""Tableau de bord décisionnel (HTML autonome) généré à partir des KPIs : reports/decision_report.html.

3 blocs = 3 décisions du responsable IA / data.
"""
import base64, glob, io, json, os
from datetime import datetime
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from config import settings as S

COLORS = {"PRIORISER": "#2E7D32", "MAINTENIR": "#1F4E9C", "SURVEILLER (qualité)": "#E67E22", "ABANDONNER": "#C0392B"}


def fig_to_img(fig):
    buf = io.BytesIO(); fig.savefig(buf, format="png", dpi=130, bbox_inches="tight"); plt.close(fig)
    return f'<img src="data:image/png;base64,{base64.b64encode(buf.getvalue()).decode()}"/>'


def chart_sources(k):
    k = k.sort_values("part_darija")
    fig, ax = plt.subplots(figsize=(7, 0.6 + 0.5 * len(k)))
    ax.barh(k["source_id"], 100 * k["part_darija"], color=[COLORS.get(r, "#777") for r in k["recommandation"]])
    for y, (v, r) in enumerate(zip(k["part_darija"], k["recommandation"])):
        ax.text(100 * v + 1, y, f"{100 * v:.1f} %  {r}", va="center", fontsize=9)
    ax.set_xlabel("Part de vraie Darija (%)"); ax.set_xlim(0, 115); ax.spines[["top", "right"]].set_visible(False)
    return fig_to_img(fig)


def chart_progress(kpi, daily):
    fig, ax = plt.subplots(figsize=(7, 3))
    if len(daily):
        ax.plot(daily["jour"], daily["mots"].cumsum(), marker="o", color="#1F4E9C", label="Mots Gold cumulés")
    ax.axhline(kpi["objectif_mots"], color="#C0392B", ls="--", label="Objectif")
    ax.set_ylim(bottom=0); ax.set_ylabel("Mots"); ax.legend(frameon=False); ax.spines[["top", "right"]].set_visible(False)
    plt.setp(ax.get_xticklabels(), rotation=30, ha="right")
    return fig_to_img(fig)


def chart_models():
    rows = []
    for m in glob.glob(os.path.join(S.MODEL_DIR, "v*", "metrics.json")):
        d = json.load(open(m)); rows.append((d["version"], d["f1"], d.get("f1_darija", None)))
    if not rows:
        return "<p>Aucun modèle entraîné.</p>"
    df = pd.DataFrame(rows, columns=["version", "f1", "f1_darija"]).sort_values("version")
    fig, ax = plt.subplots(figsize=(7, 3))
    ax.plot(df["version"], df["f1"], marker="o", label="F1 global", color="#1F4E9C")
    ax.plot(df["version"], df["f1_darija"], marker="s", label="F1 Darija", color="#2E7D32")
    ax.set_ylim(0, 1.05); ax.legend(frameon=False); ax.spines[["top", "right"]].set_visible(False)
    plt.setp(ax.get_xticklabels(), rotation=30, ha="right")
    return fig_to_img(fig)


def main():
    kpi = json.load(open(os.path.join(S.REPORTS, "kpi_corpus.json")))
    k = pd.read_csv(os.path.join(S.REPORTS, "kpi_sources.csv"))
    daily_p = os.path.join(S.REPORTS, "gold_par_jour.csv")
    daily = pd.read_csv(daily_p) if os.path.exists(daily_p) else pd.DataFrame(columns=["jour", "mots"])
    table = k[[c for c in ["source_id", "nom", "statut", "n_silver", "n_quarantaine", "part_darija", "taux_rejet",
                           "taux_doublons", "n_gold", "recommandation"] if c in k.columns]].to_html(index=False, border=0)
    ready = "OUI" if kpi["corpus_pret"] else "PAS ENCORE"
    retrain = "OUI" if kpi["reentrainement_conseille"] else "NON"
    html = f"""<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8"><title>AtlasCorpus — Tableau de bord</title>
<style>body{{font-family:Helvetica,Arial,sans-serif;max-width:980px;margin:24px auto;color:#222}}
h1{{color:#1F4E9C}} h2{{color:#C0392B;margin-top:34px}} .kpis{{display:flex;gap:14px;flex-wrap:wrap}}
.k{{background:#EAF1FC;border-radius:8px;padding:10px 16px;min-width:150px}} .k b{{font-size:22px;display:block}}
table{{border-collapse:collapse;font-size:13px;width:100%}} th,td{{padding:5px 8px;border-bottom:1px solid #ddd;text-align:left}}
th{{background:#1F4E9C;color:#fff}} .d{{background:#FFF8E6;border-left:4px solid #C9A227;padding:8px 12px}}</style></head><body>
<h1>AtlasCorpus — Tableau de bord du responsable IA</h1>
<p>Généré le {datetime.now():%d/%m/%Y %H:%M}</p>
<div class="kpis"><div class="k">Documents Gold<b>{kpi['docs_gold']}</b></div>
<div class="k">Mots Gold<b>{kpi['mots_gold']:,}</b></div><div class="k">Objectif atteint<b>{kpi['pct_objectif']} %</b></div>
<div class="k">Part arabizi<b>{100 * kpi['part_arabizi']:.1f} %</b></div><div class="k">Prédictions incertaines (24 h)<b>{100 * kpi['part_incertaine_24h']:.1f} %</b></div></div>
<h2>Décision 1 — Prioriser ou abandonner une source ?</h2>
<p class="d">Règle : moins de 5 % de Darija sur au moins 100 documents → ABANDONNER ; au moins 30 % → PRIORISER.
La décision se reporte dans le registre PostgreSQL (colonne <code>statut</code>) ; le producteur en tient compte en 30 s.</p>
{chart_sources(k)}{table}
<h2>Décision 2 — Le corpus est-il prêt ? <span style="color:#1F4E9C">{ready}</span></h2>
<p class="d">Prêt si l'objectif de {kpi['objectif_mots']:,} mots est atteint avec au moins 2 sources.</p>
{chart_progress(kpi, daily)}
<h2>Décision 3 — Faut-il réentraîner le classifieur ? <span style="color:#1F4E9C">{retrain}</span></h2>
<p class="d">Signal : plus de {100 * kpi['seuil_reentrainement']:.0f} % de prédictions avec un score &lt; 0,6 sur 24 h.
Airflow lance alors l'entraînement ; le nouveau modèle n'est mis en service que si son F1 est au moins aussi bon.</p>
{chart_models()}
</body></html>"""
    out = os.path.join(S.REPORTS, "decision_report.html")
    open(out, "w", encoding="utf-8").write(html)
    print(f"Tableau de bord : {out}")


if __name__ == "__main__":
    main()
