"""DAG AtlasCorpus : la partie « lots » autour du streaming.

vérifier le pipeline -> construire le cube et les KPIs -> réentraîner si besoin -> publier le tableau de bord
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
PY = f"cd {HOME} && python"


def check_pipeline():
    bronze = os.path.join(LAKE, "bronze", "web", "_delta_log")
    silver = os.path.join(LAKE, "silver", "documents", "_delta_log")
    if not (os.path.isdir(bronze) and os.path.isdir(silver)):
        raise RuntimeError("Bronze/Silver absents : le streaming ne tourne pas (docker compose up stream).")


def choose_training():
    try:
        sig = json.load(open(os.path.join(REPORTS, "retrain_signal.json")))
    except FileNotFoundError:
        return "skip_training"
    return "train_classifier" if sig.get("retrain") else "skip_training"


default_args = {"owner": "salma", "retries": 1, "retry_delay": timedelta(minutes=2)}

with DAG(dag_id="atlascorpus_decisionnel", start_date=datetime(2026, 12, 1), schedule="@hourly",
         catchup=False, default_args=default_args, tags=["atlascorpus", "kappa", "mlops"],
         doc_md=__doc__) as dag:
    check = PythonOperator(task_id="check_pipeline", python_callable=check_pipeline)
    cube = BashOperator(task_id="build_cube_kpis", bash_command=f"{PY} spark/build_cube.py")
    branch = BranchPythonOperator(task_id="retrain_needed", python_callable=choose_training)
    train = BashOperator(task_id="train_classifier", bash_command=f"{PY} ml/train_classifier.py")
    skip = EmptyOperator(task_id="skip_training")
    report = BashOperator(task_id="publish_dashboard", bash_command=f"{PY} dashboards/make_report.py",
                          trigger_rule="none_failed_min_one_success")
    check >> cube >> branch >> [train, skip] >> report
