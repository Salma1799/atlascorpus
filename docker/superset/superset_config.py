import os
SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "change-me")
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"
FEATURE_FLAGS = {"DASHBOARD_RBAC": True}     # accès aux tableaux de bord par rôle
WTF_CSRF_ENABLED = True
