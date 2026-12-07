#!/bin/bash
# Initialisation de Superset : base interne, compte admin, rôles, comptes par rôle, connexion à PostgreSQL.
set -e
pip install -q psycopg2-binary 2>/dev/null || true
superset db upgrade
superset fab create-admin --username admin --firstname Admin --lastname Atlas \
  --email admin@atlas.local --password admin 2>/dev/null || true
superset init
# Comptes nominatifs par rôle (fiche : « comptes nominatifs sur Superset »)
superset fab create-user --role Alpha --username analyste --firstname Analyste --lastname BI \
  --email analyste@atlas.local --password analyste 2>/dev/null || true
superset fab create-user --role Gamma --username decideur --firstname Responsable --lastname IA \
  --email decideur@atlas.local --password decideur 2>/dev/null || true
# Connexion à la base analytique (tables Gold copiées par spark/build_cube.py)
superset set-database-uri -d "AtlasCorpus Gold" \
  -u "postgresql+psycopg2://atlas:atlas@postgres:5432/registry" 2>/dev/null || true
exec gunicorn --bind 0.0.0.0:8088 --workers 2 --timeout 120 "superset.app:create_app()"
