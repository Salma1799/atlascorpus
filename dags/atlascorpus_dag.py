"""DAG AtlasCorpus — orchestration de la chaîne autour du streaming Kappa.

  vérifier le streaming ─> purge RGPD du Bronze ─> cube + KPIs (+ copie pour Superset)
        ─> catalogue de métadonnées
        ─> réentraînement ? (dérive / incertitude) ─> entraînement MLlib + MLflow | rien
        ─> tableau de bord HTML
"""
import json, os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

HOME = os.environ.get("ATLAS_HOME", "/opt/atlas")
REPORTS = os.environ.get("REPORTS_PATH", f"{HOME}/reports")
LAKE = os.environ.get("LAKE_PATH", f"{HOME}/lake")
PY = f"cd {HOME} && SPARK_DRIVER_MEMORY=3g python"


def check_pipeline():
    if LAKE.startswith("s3a://"):          # lake sur MinIO : la vérification se fait dans build_cube
        return
    for table in ("bronze/web", "silver/documents"):
        if not os.path.isdir(os.path.join(LAKE, table, "_delta_log")):
            raise RuntimeError(f"{table} absente : le streaming ne tourne pas (docker compose up -d stream).")


def choose_training():
    try:
        sig = json.load(open(os.path.join(REPORTS, "retrain_signal.json")))
    except FileNotFoundError:
        return "skip_training"
    return "train_classifier" if sig.get("retrain") else "skip_training"


default_args = {"owner": "atlascorpus", "retries": 1, "retry_delay": timedelta(minutes=2)}

with DAG(dag_id="atlascorpus_decisionnel", start_date=datetime(2026, 12, 1), schedule="@hourly",
         catchup=False, max_active_runs=1, default_args=default_args,
         tags=["atlascorpus", "kappa", "mlops", "rgpd"], doc_md=__doc__) as dag:
    check = PythonOperator(task_id="check_streaming", python_callable=check_pipeline)
    purge = BashOperator(task_id="purge_bronze_rgpd", bash_command=f"{PY} scripts/purge_bronze.py")
    cube = BashOperator(task_id="build_cube_kpis", bash_command=f"{PY} spark/build_cube.py")
    catalog = BashOperator(task_id="update_catalog", bash_command=f"{PY} scripts/build_catalog.py")
    branch = BranchPythonOperator(task_id="retrain_needed", python_callable=choose_training)
    train = BashOperator(task_id="train_classifier", bash_command=f"{PY} ml/train_classifier.py")
    skip = EmptyOperator(task_id="skip_training")
    report = BashOperator(task_id="publish_dashboard", bash_command=f"{PY} dashboards/make_report.py",
                          trigger_rule="none_failed_min_one_success")
    check >> purge >> cube >> [catalog, branch]
    branch >> [train, skip] >> report
