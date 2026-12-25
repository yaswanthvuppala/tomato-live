#!/usr/bin/env bash
set -euo pipefail

# Daily compressed PostgreSQL backup for Tomato Live (Option A).
# Add to crontab via `crontab -e`:
#   0 3 * * * /opt/tomato-live/deploy/backup-postgres.sh >> /var/log/tomato-backup.log 2>&1

APP_DIR="${APP_DIR:-/opt/tomato-live}"
BACKUP_DIR="${BACKUP_DIR:-/var/backups/tomato-live}"
KEEP_DAYS="${KEEP_DAYS:-14}"

if [ ! -f "${APP_DIR}/.env.prod" ]; then
  echo "ERROR: ${APP_DIR}/.env.prod not found" >&2
  exit 1
fi

set -a
# shellcheck disable=SC1091
source "${APP_DIR}/.env.prod"
set +a

mkdir -p "${BACKUP_DIR}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_FILE="${BACKUP_DIR}/tomato_live_${STAMP}.sql.gz"

docker compose -f "${APP_DIR}/docker-compose.prod.yml" --env-file "${APP_DIR}/.env.prod" \
  exec -T postgres pg_dump -U "${POSTGRES_USER}" -d "${POSTGRES_DB}" | gzip > "${OUT_FILE}"

# Prune local backups older than KEEP_DAYS.
find "${BACKUP_DIR}" -name 'tomato_live_*.sql.gz' -type f -mtime "+${KEEP_DAYS}" -delete

# Optional offsite S3 upload (if S3_BACKUP_BUCKET is set and the EC2 instance role allows s3:PutObject).
if [ -n "${S3_BACKUP_BUCKET:-}" ]; then
  aws s3 cp "${OUT_FILE}" "s3://${S3_BACKUP_BUCKET}/backups/$(basename "${OUT_FILE}")" --sse AES256
fi

echo "Backup completed: ${OUT_FILE}"

