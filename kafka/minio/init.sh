#!/bin/bash
# Crée les buckets et les zones du lakehouse dans MinIO (idempotent : relançable sans erreur).
# Lancé par le conteneur "minio-init" (même image que minio, qui contient bash et le client mc).
set -euo pipefail

ENDPOINT="${MINIO_ENDPOINT:-http://minio:9000}"
: "${MINIO_ROOT_USER:?MINIO_ROOT_USER manquant (voir .env)}"
: "${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD manquant (voir .env)}"

echo "Connexion à MinIO sur $ENDPOINT..."
for i in $(seq 1 30); do
  if mc alias set market "$ENDPOINT" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; then break; fi
  [ "$i" -eq 30 ] && { echo "MinIO injoignable après 30 essais" >&2; exit 1; }
  sleep 2
done

# lakehouse   : les 4 zones (tables Delta écrites par Spark)
# checkpoints : offsets et état des requêtes Spark Streaming (reprise après panne)
# backups     : pg_dump de PostgreSQL (sauvegardes, fermé à Spark)
for bucket in lakehouse checkpoints backups; do
  mc mb --ignore-existing "market/$bucket"
done

# S3 n'a pas de vrais dossiers : un objet vide ".keep" rend chaque zone visible avant la première écriture.
# raw         : événements bruts, tels que reçus de Kafka (jamais modifiés)
# staging     : nettoyés, typés, email pseudonymisé
# curated     : propres, dédoublonnés, contrôlés (qualité)
# consumption : agrégats prêts pour les équipes (dashboard, BI)
for zone in raw staging curated consumption; do
  if ! mc stat "market/lakehouse/$zone/.keep" >/dev/null 2>&1; then
    printf '' | mc pipe "market/lakehouse/$zone/.keep" >/dev/null
  fi
done

# Compte de Spark (master, worker, streaming, batch) : lecture/écriture sur lakehouse et checkpoints
# seulement. Le bucket backups (pg_dump) et l'administration de MinIO lui sont fermés.
SPARK_USER="${MINIO_SPARK_USER:-spark_lakehouse}"
: "${MINIO_SPARK_PASSWORD:?MINIO_SPARK_PASSWORD manquant (voir .env)}"
cat > /tmp/spark-lakehouse-policy.json <<'JSON'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketMultipartUploads"],
      "Resource": ["arn:aws:s3:::lakehouse", "arn:aws:s3:::checkpoints"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject",
                 "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"],
      "Resource": ["arn:aws:s3:::lakehouse/*", "arn:aws:s3:::checkpoints/*"]
    }
  ]
}
JSON
mc admin policy create market spark-lakehouse /tmp/spark-lakehouse-policy.json >/dev/null
# "user add" sur un compte existant met juste son mot de passe à jour : relançable
mc admin user add market "$SPARK_USER" "$MINIO_SPARK_PASSWORD" >/dev/null
# pas de grep dans l'image Chainguard : test de chaîne en bash
if [[ "$(mc admin user info market "$SPARK_USER")" != *spark-lakehouse* ]]; then
  mc admin policy attach market spark-lakehouse --user "$SPARK_USER" >/dev/null
fi
echo "Compte $SPARK_USER : politique spark-lakehouse (lakehouse + checkpoints)."

# Compte des sauvegardes PostgreSQL (ops/backup) : bucket backups seulement
: "${MINIO_BACKUP_PASSWORD:?MINIO_BACKUP_PASSWORD manquant (voir .env)}"
cat > /tmp/backup-policy.json <<'JSON'
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": ["arn:aws:s3:::backups"] },
    { "Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject"], "Resource": ["arn:aws:s3:::backups/*"] }
  ]
}
JSON
mc admin policy create market postgres-backup /tmp/backup-policy.json >/dev/null
mc admin user add market backup_writer "$MINIO_BACKUP_PASSWORD" >/dev/null
if [[ "$(mc admin user info market backup_writer)" != *postgres-backup* ]]; then
  mc admin policy attach market postgres-backup --user backup_writer >/dev/null
fi
# 14 jours de sauvegardes, les plus vieilles sont supprimées par MinIO
if [[ "$(mc ilm rule ls market/backups 2>/dev/null || true)" != *14* ]]; then
  mc ilm rule add --expire-days 14 market/backups >/dev/null
fi
echo "Compte backup_writer : bucket backups, rétention 14 jours."

echo "--- contenu :"
mc ls market
mc ls market/lakehouse
echo "Buckets prêts."
