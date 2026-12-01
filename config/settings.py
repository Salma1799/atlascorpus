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
MODEL_DIR = os.path.join(LAKE, "models", "lang_classifier")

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
