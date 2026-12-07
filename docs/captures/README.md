# Captures — partie Salma (ingestion, lakehouse et qualité, analytics et ML)

## Version 1 — pipeline Kappa en médaillon (1er–2 décembre 2026)
| Fichier | Ce qu'on voit |
|---|---|
| 01_streaming_premiers_lots.png | Streaming Spark : modèle chargé, premiers micro-lots Silver/Gold, Great Expectations OK |
| 02_streaming_lots_suite.png | Micro-lots suivants, durée par lot |
| 03_compteurs_medaillon_v1.png | Compteurs Bronze / Silver / Quarantaine / Gold |
| 04_dashboard_decision1_sources.png | Tableau de bord — décision 1 : prioriser / abandonner une source (FineWeb 0,05 % → ABANDONNER) |
| 05_dashboard_decision2_corpus_pret.png | Décision 2 : le corpus est-il prêt ? |
| 06_dashboard_decision3_reentrainement.png | Décision 3 : faut-il réentraîner le classifieur ? (F1 des modèles) |
| 07_boucle_decision_registre_producteur.png | Boucle de décision : UPDATE du registre → le producteur arrête FineWeb |

## Version 2 — conformité cahier des charges (7 décembre 2026)
| Fichier | Ce qu'on voit |
|---|---|
| 10_debezium_connecteur_enregistre.png | Connecteur Debezium enregistré dans Kafka Connect |
| 11_debezium_running.png | Connecteur et tâche CDC à l'état RUNNING |
| 12_cdc_update_postgresql.png | Modification du registre des sources dans PostgreSQL |
| 13_cdc_evenements_kafka.png | Événements CDC dans Kafka : copie initiale (`__op: r`) puis modifications (`__op: u`) |
| 14_producteur_lecture_cdc.png | Le producteur lit le registre via Debezium ; FineWeb absent des sources actives |
| 15_producteur_messages_envoyes.png | Producteur : messages envoyés dans Kafka |
| 16_rejeu_kappa_lots.png | Rejeu Kappa : 1 lot de 22 443 docs (échec) puis 6 lots bornés de ~4 000 docs (24–52 s) |
| 17_rejeu_kappa_compteurs.png | Après rejeu : Bronze 23 452, Silver 21 277, Quarantaine 988, Gold 8 980 (≈ 4 min 40 s) |
| 18_kpis_v2_sources.png | Indicateurs v2 (fiche) et recommandations par source |
