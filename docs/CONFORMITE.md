# Conformité au cahier des charges et à la fiche de proposition

| Exigence | Source | Implémentation | Fichier(s) | Démonstration |
|---|---|---|---|---|
| Ingestion en flux (Kafka Connect, Debezium ou NiFi) | CDC §1 | **NiFi** (RSS + fichiers WET → `raw.rss`, `raw.wet`) et **Debezium** (CDC du registre → `registry.public.sources`) | `docker-compose.yml` (profil ingestion), `docker/debezium/registry-connector.json`, `docs/GUIDE_V2.md` §3–4 | Un `UPDATE` du registre apparaît dans Kafka puis change les sources collectées |
| Au moins une source en flux ou CDC | CDC §2 | RSS en flux (NiFi) + registre en CDC (Debezium) | idem | idem |
| Schema Registry + Avro | Fiche §6 | `raw.web` en Avro, schéma versionné `raw.web-value` | `ingestion/avro_wire.py`, `ingestion/producer.py` | http://localhost:8081/subjects |
| Delta Lake | CDC §1, §3 | Bronze / Silver / Gold en Delta | `spark/common.py` | `scripts/counts.py` |
| Delta Lake sur MinIO | Fiche §3 | `LAKE_PATH=s3a://atlas-lake/lake` (profil minio) | `spark/common.py`, `docker/minio/` | Console MinIO http://localhost:9001 |
| Bronze : brut, sans perte, horodatage + source | CDC §3 | `value` + `value_bin` (octets exacts), `topic`, `key`, `kafka_ts`, `ingested_at` ; registre CDC en `bronze/registry_cdc` | `spark/stream_pipeline.py` | — |
| Silver : nettoyé, dédupliqué, typé, conforme | CDC §3 | Nettoyage, masquage PII, dédoublonnage `doc_id` (MERGE), langue prédite | `spark/transforms.py`, `spark/stream_pipeline.py` | — |
| Great Expectations à l'entrée de Silver | CDC §1, §3 | 7 attentes par micro-lot + quarantaine | `spark/quality.py` | `reports/quality/*.json` |
| Gold : cube, features ML, indicateurs | CDC §3 | `cube_corpus`, `features`, `kpi_sources`, `kpi_corpus`, `drift` | `spark/build_cube.py` | Superset |
| Cube Spark SQL | CDC §1 | `GROUP BY CUBE(source, jour, langue, écriture, qualité, statut)` | `spark/build_cube.py` | Superset (tableau croisé) |
| Spark MLlib + feature engineering métier | CDC §1 | n-grammes de caractères, part d'arabe, arabizi 3/7/9, mots Darija, longueur | `ml/features.py` | MLflow |
| MLflow (précision, rappel, F1) | CDC §1, fiche §4 | Métriques globales et par classe, promotion si F1 ≥ ancien | `ml/train_classifier.py` | http://localhost:5000 |
| DAG Airflow pour toute la chaîne | CDC §1 | vérification → purge RGPD → cube → catalogue → réentraînement conditionnel → tableau de bord | `dags/atlascorpus_dag.py` | http://localhost:8080 |
| Dashboard métier (Superset) | CDC §1 | 5 indicateurs de la fiche, comptes par rôle | `docker/superset/`, `docs/GUIDE_V2.md` §6 | http://localhost:8088 |
| Monitoring temps réel (Grafana) | CDC §1 | Débit Kafka, retard des micro-lots, volume par couche, état GE | `spark/metrics.py`, `docker/grafana/` | http://localhost:3000 |
| Catalogue de métadonnées | CDC §1 | Catalogue (propriétaires, sensibilité, rôles, lignage + schémas Delta) ; OpenMetadata en option | `catalog/catalog.json`, `scripts/build_catalog.py` | `reports/catalog.html` |
| Sécurité | CDC §1, fiche §5 | Comptes MinIO par rôle (pipeline / analyste Gold en lecture), comptes Superset nominatifs (admin / analyste / decideur), secrets dans `.env` | `docker/minio/`, `docker/superset/init.sh`, `.env.example` | — |
| RGPD : minimisation | Fiche §5 | Masquage `[EMAIL]` `[TEL]` `[CIN]` dès Silver ; Gold sans donnée identifiable | `spark/transforms.py` | Requête sur Silver |
| RGPD : conservation | Fiche §5 | Purge du Bronze au-delà de 30 jours (DAG) | `scripts/purge_bronze.py` | Tâche Airflow |
| RGPD : droit à l'effacement | Fiche §5 | `DELETE` + `VACUUM` dans toutes les couches | `scripts/rgpd_delete.py` | Démo |
| Kappa : rejeu depuis Kafka, temps mesuré | CDC §3, fiche §3 | Tables et checkpoints supprimés, relecture depuis l'offset 0, durée affichée | `scripts/replay.sh`, `scripts/wait_replay.py` | Démo |
| Indicateur : rendement par source | Fiche §4 | `part_darija` + recommandation | `spark/build_cube.py` | Superset |
| Indicateur : taux de doublons | Fiche §4 | `taux_doublons`, recommandation « ÉCARTER (recopie) » | idem | Superset |
| Indicateur : volume par jour/cumulé + date | Fiche §4 | `volume_par_jour`, `date_objectif_projetee` | idem | Superset |
| Indicateur : précision vérifiée à la main | Fiche §4 | Échantillon de 100 docs Gold annotés | `scripts/export_annotation.py` | Superset |
| Indicateur : dérive (arabizi, longueur) | Fiche §4 | Écart 24 h / historique → réentraînement | `spark/build_cube.py`, DAG | Superset + Airflow |
| Livrables : dépôt Git, README, docker-compose, données | CDC §4 | Ce dépôt + `scripts/download_data.py`, `scripts/download_wet.py` | — | — |
| Rapport 15–20 p., soutenance 10–15 diapos, fiche de contribution | CDC §4 | À rédiger (`docs/fiche_contribution.md`) | — | — |
