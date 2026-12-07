# AtlasCorpus — Plateforme Data Streaming temps réel (Spark) & MLOps pour un corpus Darija

Projet du module **Processus décisionnel et Big Data** — ENSA Berrechid (ISIBD).

**Le problème :** le web marocain contient très peu de vraie Darija (moins de 1 % de FineWeb-2 `ary_Arab`).
**Le décideur :** le responsable IA / data qui construit un corpus pour entraîner un LLM marocain.
**Ses 3 décisions :** ① prioriser ou abandonner une source · ② le corpus est-il prêt ? · ③ faut-il réentraîner le classifieur ?

> **Version 2** : conforme au cahier des charges et à la fiche de proposition (NiFi, Debezium, Schema Registry,
> MinIO, Superset, Grafana, catalogue, RGPD). Correspondance exigence par exigence : [`docs/CONFORMITE.md`](docs/CONFORMITE.md).
> Intégration pas à pas, par profils Docker : [`docs/GUIDE_V2.md`](docs/GUIDE_V2.md).

## Architecture v2

```
 NiFi ── RSS (InvokeHTTP → SplitXml) ───────────────► Kafka raw.rss ┐
 NiFi ── fichiers WET Common Crawl (GetFile → Split) ► Kafka raw.wet ├─► BRONZE (Delta, brut, sans perte)
 Producteur ── historique FineWeb-2 (Avro + Schema Registry) ► raw.web┘        │
 PostgreSQL registre ── Debezium (CDC) ► Kafka registry.public.sources ─► BRONZE registry_cdc
                                                                             ▼  Spark Structured Streaming (Kappa)
                     Great Expectations ─► SILVER (nettoyé, dédupliqué, PII masquées, langue MLlib) ─► QUARANTAINE
                                                     ▼
                     GOLD : corpus Darija · features ML · cube · KPIs · dérive   (Delta Lake, disque ou MinIO)
                        │                     │                     │
            Superset (5 indicateurs)   MLflow (runs, promotion)   Catalogue (propriétaires, sensibilité, lignage)
 Grafana ◄ Prometheus ◄ Pushgateway ◄ métriques du streaming      Airflow : purge RGPD → cube → réentraînement → rapports
```

## Architecture v1 (Kappa + médaillon)

```
Sources (FineWeb-2, RSS, seed) ──► Producteur ──► KAFKA raw.web (rétention infinie = source de vérité)
        ▲                                                │
        │ statut active / abandonnée                     ▼  Spark Structured Streaming (un seul chemin)
 PostgreSQL : registre des sources          BRONZE (brut, Delta) ──► nettoyage + masquage [EMAIL][TEL][CIN]
        ▲                                                │            + règles + Great Expectations
        │ décision                                       ├──► QUARANTAINE (lignes rejetées)
 Tableau de bord ◄── KPIs ◄── CUBE Spark SQL ◄── GOLD ◄──┴──► SILVER (+ langue prédite par Spark MLlib)
                                                  (Darija sûre, dédoublonnée par MERGE)
 Airflow : cube + KPIs → réentraînement si besoin (MLflow) → tableau de bord        Rejeu : relire Kafka depuis l'offset 0
```

| Exigence du cahier des charges | Implémentation |
|---|---|
| Ingestion temps réel | Producteur Python → Kafka (topic `raw.web`) |
| Traitement Spark | Spark Structured Streaming (`spark/stream_pipeline.py`) |
| Architecture Lambda ou Kappa | **Kappa** : un seul chemin, rejeu depuis Kafka (`scripts/replay.sh`) |
| Médaillon | Bronze / Silver / Gold en **Delta Lake** (`lake/`) |
| Qualité des données | **Great Expectations** à l'entrée de Silver + table de quarantaine |
| Machine learning | Classifieur de langue **Spark MLlib** (`ml/`) |
| MLOps | **MLflow** (suivi des runs) + promotion du modèle si F1 ≥ ancien + rechargement à chaud |
| Orchestration | **Airflow** (`dags/atlascorpus_dag.py`) |
| Décisionnel | Cube `GROUP BY CUBE` Spark SQL + KPIs + tableau de bord HTML |
| RGPD | Masquage des données personnelles, droit à l'effacement (`DELETE` + `VACUUM`) |
| Déploiement | **Docker Compose** |

## Prérequis

- Docker Desktop avec **au moins 6 Go de RAM** (8 Go conseillés) — *Settings → Resources*
- Une connexion internet (première construction : images + bibliothèques Spark)

## Lancer le projet pas à pas

```bash
# 1. Construire et démarrer l'infrastructure (10-15 min la première fois)
cp .env.example .env
docker compose up -d --build kafka postgres mlflow spark-app

# 2. Télécharger les vraies données (facultatif : sans internet, le seed intégré suffit)
docker compose exec spark-app python scripts/download_data.py --lid 20000 --docs 5000

# 3. Entraîner le premier classifieur (suivi dans MLflow : http://localhost:5000)
docker compose exec spark-app python ml/train_classifier.py

# 4. Démarrer l'ingestion et le streaming
docker compose up -d producer stream
docker compose logs -f stream          # on voit les micro-lots : silver / quarantaine / GE

# 5. Compter les lignes de chaque couche
docker compose exec spark-app python scripts/counts.py

# 6. Démarrer Airflow (http://localhost:8080, admin / admin) et lancer le DAG « atlascorpus_decisionnel »
docker compose up -d --build airflow

# 7. (ou à la main) cube + KPIs + tableau de bord
docker compose exec spark-app python spark/build_cube.py
docker compose exec spark-app python dashboards/make_report.py
# -> ouvrir reports/decision_report.html dans le navigateur
```

Interfaces : Spark UI http://localhost:4040 · MLflow http://localhost:5000 · Airflow http://localhost:8080

## Scénario de démonstration (10 min)

1. **Le flux arrive** : `docker compose logs -f stream` puis `scripts/counts.py`.
2. **Qualité + RGPD** : les rapports Great Expectations sont dans `reports/quality/` ; les téléphones et e-mails sont remplacés par `[TEL]` / `[EMAIL]` dans Silver ; les textes trop courts sont en quarantaine.
3. **Décision 1** : ouvrir `reports/decision_report.html`, puis appliquer la décision dans le registre :
   ```bash
   docker compose exec postgres psql -U atlas -d registry \
     -c "UPDATE sources SET statut='abandonnee', decision_le=now() WHERE source_id='rss_le360';"
   ```
   Le producteur affiche la nouvelle liste de sources actives sous 30 s.
4. **MLOps** : relancer `ml/train_classifier.py` → nouveau run dans MLflow ; le streaming recharge le modèle promu sans redémarrer.
5. **Rejeu Kappa** : `bash scripts/replay.sh` → Bronze, Silver et Gold sont reconstruits en relisant Kafka.
6. **Droit à l'effacement** : `docker compose exec spark-app python scripts/rgpd_delete.py --url "seed://doc/12"`.
7. **Airflow** : déclencher le DAG ; la branche `train_classifier` ou `skip_training` dépend du signal de réentraînement.

## Arborescence

```
config/settings.py        configuration (variables d'environnement)
ingestion/producer.py     producteur Kafka + lecture du registre
spark/stream_pipeline.py  streaming Kappa : Kafka → Bronze → Silver/Quarantaine → Gold
spark/transforms.py       nettoyage, masquage PII, règles, classification, Gold
spark/quality.py          Great Expectations
spark/build_cube.py       cube Spark SQL + KPIs décisionnels
ml/                       features + entraînement Spark MLlib + MLflow
dags/                     DAG Airflow
dashboards/make_report.py tableau de bord HTML
scripts/                  téléchargement, rejeu, comptage, effacement RGPD
tests/smoke_test.py       test de bout en bout sans Kafka (LAKE_FORMAT=parquet)
```

## Dépannage

| Problème | Solution |
|---|---|
| `stream` redémarre en boucle | Attendre que Kafka soit `healthy` ; vérifier `docker compose logs stream` |
| Mémoire insuffisante | Arrêter Airflow pendant le développement ; `SPARK_DRIVER_MEMORY=1g` |
| Permission refusée sur `lake/` (Linux) | `sudo chmod -R a+rwX lake reports` |
| Pas d'accès à Hugging Face | Ignorer l'étape 2 : le seed `data/seed/lid_seed.csv` est utilisé |
| Repartir de zéro | `docker compose down -v && rm -rf lake/* reports/*` |

## Limites et perspectives

- Schema Registry / Avro, NiFi et Debezium (CDC du registre) : prévus en extension.
- Dédoublonnage exact (empreinte SHA-256) → MinHash LSH pour les quasi-doublons.
- Kafka conserve les messages bruts : en production, rétention limitée ou topic compacté pour l'effacement RGPD.
- Supervision : Prometheus + Grafana ; catalogue : OpenMetadata.
- Déploiement Google Cloud (Dataproc, Managed Kafka, Composer, BigQuery) ; LLM Darija affiné avec LoRA.
