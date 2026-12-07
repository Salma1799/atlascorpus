# Guide d'intégration de la version 2 (conforme au cahier des charges)

La version 2 ajoute ce que promettent la fiche et le cahier des charges : **NiFi, Debezium, Schema Registry,
MinIO, Superset, Prometheus + Grafana, catalogue, purge RGPD, Silver dédupliqué, Gold features, indicateurs
de la fiche**. On l'intègre **phase par phase** : chaque phase se termine par une vérification et une capture.

> **Règles pour un PC portable**
> - Au moins **20 Go libres** sur C: et **8 Go de RAM** pour Docker (*Settings → Resources*).
> - Les services sont rangés en **profils** : on ne lance que ce qu'on montre.
> - Un seul traitement Spark lourd à la fois : `docker compose stop producer stream` avant le cube, l'entraînement ou Airflow.
> - Avant d'éteindre le PC : `docker compose --profile ingestion --profile viz --profile mlops stop`.

| Phase | Ajoute | Mémoire en plus | Téléchargement |
|---|---|---|---|
| 1 | Code v2 + Debezium (CDC) + Schema Registry (Apicurio) | ~1 Go | ~1 Go d'images |
| 2 | NiFi (RSS + WET) | ~1,5 Go | ~1,5 Go + 1 fichier WET (~80 Mo) |
| 3 | Superset + Prometheus + Grafana | ~1,5 Go | ~1,5 Go |
| 4 | Airflow v2 (DAG complet) | ~1,5 Go | déjà construit |
| 5 | MinIO (facultatif mais promis dans la fiche) | ~0,3 Go | ~0,4 Go (+ ~280 Mo de bibliothèques S3) |
| 6 | Catalogue, précision manuelle, rejeu mesuré, RGPD | — | — |

---

## Phase 0 — Récupérer la version 2

```powershell
cd "$HOME\Documents\atlascorpus"
docker compose stop
# remplacer les fichiers par ceux de la version 2 (zip), puis :
copy .env.example .env      # garder ses propres valeurs si .env existe déjà
git add . ; git commit -m "Version 2 : conformité cahier des charges" ; git push
```

L'image Spark **ne change pas** (aucune nouvelle bibliothèque Python) : pas de reconstruction longue.

---

## Phase 1 — Debezium (CDC) + Schema Registry

```powershell
docker compose up -d                                  # coeur (PostgreSQL redémarre avec wal_level=logical)
Get-Content docker/postgres/migration_v2.sql | docker compose exec -T postgres psql -U atlas -d registry
docker compose stop producer stream
docker compose --profile ingestion up -d schema-registry connect connect-init
docker compose logs connect-init                      # doit afficher "state":"RUNNING"
```

**Vérifier le CDC** :
```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic registry.public.sources --from-beginning --max-messages 5
```
✅ 5 lignes JSON, une par source. Dans une 2ᵉ fenêtre, modifier le registre :
```powershell
docker compose exec postgres psql -U atlas -d registry -c "UPDATE sources SET priorite=1 WHERE source_id='rss_hespress';"
```
✅ Un nouvel événement apparaît aussitôt (`"__op":"u"`). 📸 Capture.

**Vérifier le Schema Registry** : ouvrir http://localhost:8081/apis/ccompat/v7/subjects après avoir relancé le producteur :
```powershell
docker compose up -d producer
docker compose logs --tail 5 producer
```
✅ `[schema registry] schéma raw.web-value enregistré, id=1` et `[registre] lecture par CDC Debezium`.
http://localhost:8081/apis/ccompat/v7/subjects/raw.web-value/versions/latest affiche le schéma Avro (interface web : http://localhost:8081/ui). 📸 Capture.

**Rejeu après la mise à jour** (le format des messages et du Bronze a changé) : c'est aussi la démonstration Kappa.
```powershell
docker compose stop producer
bash scripts/replay.sh          # Git Bash ; affiche la durée du rejeu
```
📸 Capture des compteurs avant/après et de la durée.

---

## Phase 2 — NiFi : RSS et fichiers WET Common Crawl

```powershell
docker compose exec spark-app python scripts/download_wet.py --files 1   # ~80 Mo dans data\wet
docker compose --profile ingestion up -d nifi
```
Ouvrir **https://localhost:8443/nifi** (accepter l'avertissement du certificat), compte `admin` / `atlascorpus2026`.

### Flux A — RSS → Kafka `raw.rss`
Glisser les processeurs depuis la barre d'outils (icône « Processor »), puis les relier.

| # | Processeur | Propriétés à régler | Relation vers la suite |
|---|---|---|---|
| 1 | **InvokeHTTP** | HTTP Method `GET` · HTTP URL `https://www.hespress.com/feed` · onglet *Scheduling* : Run Schedule `10 min` | `Response` → 2 |
| 2 | **SplitXml** | Split Depth `2` | `split` → 3 |
| 3 | **PublishKafka_2_6** | Kafka Brokers `kafka:9092` · Topic Name `raw.rss` · Use Transactions `false` · Kafka Key `rss_hespress` · Max Request Size `2 MB` | — |

Cocher « auto-terminate » pour toutes les autres relations (`Original`, `failure`, `success`…), sinon le processeur reste jaune.
Pour un 2ᵉ flux (Le360), copier-coller les 3 processeurs et changer l'URL et la clé (`rss_le360`).

### Flux B — fichiers WET → Kafka `raw.wet`

| # | Processeur | Propriétés à régler | Relation vers la suite |
|---|---|---|---|
| 1 | **GetFile** | Input Directory `/data/wet` · File Filter `.*\.warc\.wet\.gz` · Keep Source File `true` · Run Schedule `1 min` | `success` → 2 |
| 2 | **CompressContent** | Mode `decompress` · Compression Format `gzip` | `success` → 3 |
| 3 | **SplitContent** | Byte Sequence Format `Text` · Byte Sequence `WARC/1.0` · Keep Byte Sequence `true` · Byte Sequence Location `Leading` | `splits` → 4 |
| 4 | **RouteOnContent** | Match Requirement `content must contain match` · ajouter la propriété `arabe` = `[\u0600-\u06FF]{30,}` | `arabe` → 5 (auto-terminer `unmatched`) |
| 5 | **PublishKafka_2_6** | Kafka Brokers `kafka:9092` · Topic Name `raw.wet` · Use Transactions `false` · Kafka Key `commoncrawl_wet` · Max Request Size `2 MB` | — |

Le filtre `RouteOnContent` garde seulement les pages qui contiennent de l'arabe : sans lui, un fichier WET
(dizaines de milliers de pages, toutes langues) saturerait un PC portable.

Démarrer les flux (clic droit sur le fond → *Start*). Après Phase 2, mettre `Keep Source File` à `false`
ou retirer le fichier de `data\wet` pour ne pas le relire. Exporter les flux pour le dépôt :
clic droit sur le fond → *Download flow definition* → enregistrer dans `docker/nifi/atlascorpus_flow.json`.

**Vérifier** :
```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic raw.wet
docker compose up -d stream
docker compose logs -f stream        # les lots contiennent maintenant des documents rss_* et commoncrawl_wet
```
📸 Captures : les deux flux NiFi (avec les compteurs In/Out), les logs du stream.

---

## Phase 3 — Superset (dashboard métier) + Grafana (monitoring temps réel)

```powershell
docker compose stop producer stream
docker compose exec spark-app python spark/build_cube.py          # copie les tables Gold dans PostgreSQL (schéma analytics)
docker compose --profile viz up -d
docker compose start producer stream
```

### Grafana — http://localhost:3000 (admin / admin)
Le tableau de bord **« AtlasCorpus — monitoring temps réel »** est déjà installé (dossier AtlasCorpus) :
débit d'entrée Bronze, retard Kafka, durée des micro-lots, volume par couche, état Great Expectations.
Il se remplit dès que le streaming tourne (Prometheus lit le Pushgateway toutes les 10 s). 📸 Capture.

### Superset — http://localhost:8088 (admin / admin)
La connexion **« AtlasCorpus Gold »** (PostgreSQL) est créée au démarrage. Si elle n'apparaît pas :
*Settings → Database connections → + Database → PostgreSQL*, URI `postgresql+psycopg2://atlas:atlas@postgres:5432/registry`.

1. **Datasets** (*Datasets → + Dataset*, base AtlasCorpus Gold, schéma `analytics`) : `kpi_sources`, `volume_par_jour`,
   `cube_corpus`, `kpi_corpus`, `derive` (et `echantillon_annote` après la phase 6).
2. **Graphiques** (*Charts → + Chart*) — un par indicateur de la fiche :

| Graphique | Dataset | Type | Réglages | Décision |
|---|---|---|---|---|
| Rendement Darija par source | kpi_sources | Bar Chart | X : `source_id` · Métrique : MAX(`part_darija`) · Dimension : `recommandation` | Prioriser / abandonner |
| Taux de doublons par source | kpi_sources | Bar Chart | X : `source_id` · Métrique : MAX(`taux_doublons`) | Écarter les sources qui recopient |
| Volume utile cumulé | volume_par_jour | Line Chart | X : `jour` · Métrique : MAX(`mots_cumules`) | Date où le corpus sera suffisant |
| Date projetée + objectif | kpi_corpus | Table | Colonnes : `mots_gold`, `objectif_mots`, `pct_objectif`, `date_objectif_projetee`, `corpus_pret` | Lancer l'entraînement ? |
| Précision du filtre | kpi_corpus | Big Number | Métrique : MAX(`precision_filtre_manuelle`) | Valider le corpus |
| Dérive des textes entrants | derive | Table | `part_arabizi_ref`, `part_arabizi_24h`, `longueur_ref`, `longueur_24h`, `part_incertaine_24h` | Réentraîner ? |
| Cube | cube_corpus | Pivot Table | Lignes : `source_id` · Colonnes : `langue` · Métrique : SUM(`nb_docs`) · Filtres : `ecriture = TOUTES`, `qualite = TOUTES`, `statut = TOUS`, `source_id <> TOUTES`, `langue <> TOUTES` | Analyse libre |

3. **Dashboard** : *Dashboards → + Dashboard* « AtlasCorpus — Décisions », y glisser les 7 graphiques.
4. **Sécurité** : comptes créés au démarrage — `analyste/analyste` (rôle Alpha) et `decideur/decideur` (rôle Gamma).
   Donner au rôle Gamma l'accès aux datasets (*Settings → List Roles → Gamma → permissions « datasource access »* sur les 6 datasets),
   puis, dans les propriétés du dashboard, ajouter le rôle Gamma. Se connecter en `decideur` pour vérifier. 📸 Captures.

---

## Phase 4 — Airflow v2 (toute la chaîne)

```powershell
docker compose stop producer stream
docker compose --profile mlops up -d airflow
```
http://localhost:8080 → DAG `atlascorpus_decisionnel` → *Trigger*. Vue *Graph* :
`check_streaming → purge_bronze_rgpd → build_cube_kpis → update_catalog / retrain_needed → train_classifier | skip_training → publish_dashboard`.
📸 Capture tout en vert.

---

## Phase 5 — MinIO (Delta Lake sur stockage objet, comptes par rôle)

Dans `.env` : `LAKE_PATH=s3a://atlas-lake/lake`, puis :
```powershell
docker compose stop producer stream
docker compose --profile minio up -d
docker compose logs minio-init                 # "MinIO prêt : bucket atlas-lake, comptes pipeline et analyste"
docker compose up -d --force-recreate spark-app stream producer
```
Le lake repart vide sur MinIO : le streaming le **reconstruit depuis Kafka** (rejeu Kappa). La 1ʳᵉ fois,
Spark télécharge les bibliothèques S3 (~280 Mo). Console : http://localhost:9001 (admin / admin-secret-123).
Vérifier les droits : se connecter avec `analyste` / `analyste-secret-123` → seul `lake/gold` est lisible. 📸 Captures.

> Revenir au disque local : remettre `LAKE_PATH=/opt/atlas/lake` dans `.env` et recréer les conteneurs.

---

## Phase 6 — Gouvernance, qualité du filtre, RGPD, démonstrations

```powershell
# Catalogue de métadonnées -> reports\catalog.html
docker compose exec spark-app python scripts/build_catalog.py

# Précision du filtre vérifiée à la main
docker compose exec spark-app python scripts/export_annotation.py --n 100
#   ouvrir data\annotation\echantillon_a_annoter.csv dans Excel, remplir est_darija (1/0),
#   enregistrer sous data\annotation\echantillon_annote.csv, puis :
docker compose exec spark-app python spark/build_cube.py

# Droit à l'effacement
docker compose exec spark-app python scripts/rgpd_delete.py --url "seed://doc/12"

# Réentraînement avec le vrai jeu annoté (quand l'accès Hugging Face est accordé ; HF_TOKEN dans .env)
docker compose exec spark-app python scripts/download_data.py --lid 6000 --docs 0
docker compose exec spark-app python ml/train_classifier.py
```

**OpenMetadata (option, PC ≥ 16 Go de RAM)** : la fiche cite OpenMetadata. Il demande à lui seul ~6 Go de RAM
(serveur, MySQL, Elasticsearch, ingestion). Sur un PC portable, le catalogue `reports/catalog.html` couvre la même
exigence (tables, propriétaires, colonnes sensibles, lignage, rôles). Sur un PC puissant : suivre le *quickstart Docker*
officiel d'OpenMetadata, puis ajouter les services Kafka et le dossier Delta comme sources. À justifier dans le rapport.

---

## Démonstration en direct (cahier des charges : « de l'ingestion au dashboard ») — 10 min

1. **NiFi** : flux RSS et WET actifs (compteurs qui bougent).
2. **Kafka + Schema Registry** : topics `raw.*`, schéma `raw.web-value`.
3. **Grafana** : débit, retard des micro-lots, volume par couche en temps réel.
4. **Spark UI** (http://localhost:4040) : requêtes `bronze`, `bronze_registry`, `silver_gold`.
5. **Superset**, compte `decideur` : rendement par source → une source à abandonner.
6. **Décision** : `UPDATE sources SET statut='abandonnee' …` → **Debezium** → le producteur arrête la source (logs).
7. **Airflow** : DAG lancé, branche de réentraînement, **MLflow** : runs comparés.
8. **Rejeu Kappa** (vidéo préparée si le temps manque) + **effacement RGPD** + **catalogue**.
