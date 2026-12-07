#!/bin/sh
# Lakehouse sur MinIO : bucket + comptes par rôle (sécurité du cahier des charges)
set -e
until mc alias set atlas http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do
  echo "attente de MinIO..."; sleep 3; done
mc mb --ignore-existing atlas/atlas-lake
mc admin policy create atlas pipeline-rw /policies/pipeline-rw.json || true
mc admin policy create atlas analyste-gold-ro /policies/analyste-gold-ro.json || true
mc admin user add atlas "$PIPELINE_USER" "$PIPELINE_PASSWORD"
mc admin user add atlas "$ANALYST_USER" "$ANALYST_PASSWORD"
mc admin policy attach atlas pipeline-rw --user "$PIPELINE_USER" || true
mc admin policy attach atlas analyste-gold-ro --user "$ANALYST_USER" || true
echo "MinIO prêt : bucket atlas-lake, comptes $PIPELINE_USER (lecture/écriture) et $ANALYST_USER (Gold en lecture seule)"
