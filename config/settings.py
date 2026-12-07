"""Configuration centrale : tout vient des variables d'environnement (.env / docker-compose)."""
import os

ROOT = os.environ.get("ATLAS_HOME", os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "raw.web")

LAKE = os.environ.get("LAKE_PATH", os.path.join(ROOT, "lake"))
REPORTS = os.environ.get("REPORTS_PATH", os.path.join(ROOT, "reports"))
DATA_RAW = os.path.join(ROOT, "data", "raw")
DATA_SEED = os.path.join(ROOT, "data", "seed")

# "delta" en production ; "parquet" uniquement pour les tests sans Delta
LAKE_FORMAT = os.environ.get("LAKE_FORMAT", "delta")

BRONZE = os.path.join(LAKE, "bronze", "web")
SILVER = os.path.join(LAKE, "silver", "documents")
QUARANTINE = os.path.join(LAKE, "silver", "quarantine")
GOLD = os.path.join(LAKE, "gold", "darija_corpus")
CUBE = os.path.join(LAKE, "gold", "cube_corpus")
KPI_SOURCES = os.path.join(LAKE, "gold", "kpi_sources")
KPI_CORPUS = os.path.join(LAKE, "gold", "kpi_corpus")
QUALITY_LOG = os.path.join(LAKE, "silver", "quality_log")
CHECKPOINTS = os.path.join(LAKE, "_checkpoints")
# Le modèle reste sur le disque local (chargé par PipelineModel.load), même si le lake est sur MinIO
MODEL_DIR = os.path.join(ROOT, "lake", "models", "lang_classifier")

MLFLOW_TRACKING_URI = os.environ.get("MLFLOW_TRACKING_URI", "")
MLFLOW_EXPERIMENT = "atlascorpus-lang-classifier"

PG = dict(
    host=os.environ.get("PG_HOST", "localhost"),
    dbname=os.environ.get("PG_DB", "registry"),
    user=os.environ.get("PG_USER", "atlas"),
    password=os.environ.get("PG_PASSWORD", "atlas"),
)

CORPUS_TARGET_WORDS = int(os.environ.get("CORPUS_TARGET_WORDS", "50000"))
DARIJA_MIN_SCORE = float(os.environ.get("DARIJA_MIN_SCORE", "0.6"))
MIN_TEXT_LENGTH = 30
# Signal de réentraînement : part de prédictions incertaines (score < 0.6)
RETRAIN_UNCERTAIN_SHARE = float(os.environ.get("RETRAIN_UNCERTAIN_SHARE", "0.35"))

# ---------------- Version 2 (conformité cahier des charges + fiche) ----------------
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "")        # vide = messages JSON
RAW_TOPICS_PATTERN = os.environ.get("RAW_TOPICS_PATTERN", r"raw\..*")  # raw.web (producteur), raw.rss / raw.wet (NiFi)
REGISTRY_CDC_TOPIC = os.environ.get("REGISTRY_CDC_TOPIC", "registry.public.sources")  # Debezium
BRONZE_REGISTRY = os.path.join(LAKE, "bronze", "registry_cdc")
FEATURES = os.path.join(LAKE, "gold", "features")
DRIFT = os.path.join(LAKE, "gold", "drift")
BRONZE_RETENTION_DAYS = int(os.environ.get("BRONZE_RETENTION_DAYS", "30"))
PUSHGATEWAY_URL = os.environ.get("PUSHGATEWAY_URL", "")                  # ex. http://pushgateway:9091
ANALYTICS_SCHEMA = "analytics"                                           # tables lues par Superset
ANNOTATION_FILE = os.path.join(ROOT, "data", "annotation", "echantillon_annote.csv")
DRIFT_THRESHOLD = float(os.environ.get("DRIFT_THRESHOLD", "0.15"))      # écart relatif déclenchant le réentraînement

# MinIO (S3) : activé quand LAKE_PATH commence par s3a://
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "")
S3_SECRET_KEY = os.environ.get("S3_SECRET_KEY", "")
