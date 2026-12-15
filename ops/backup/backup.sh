#!/bin/sh
# Sauvegarde de PostgreSQL dans MinIO (bucket backups), et test de restauration.
#   backup.sh backup        pg_dump (format custom, compressé) -> backups/postgres/market-<date>.dump + latest.dump
#   backup.sh restore-test  restaure latest.dump dans une base jetable, compare les lignes table par table
#                           avec la vraie base, puis supprime la base jetable (la vraie base n'est jamais touchée)
#   backup.sh loop          chaque nuit à BACKUP_HOUR (UTC) : backup puis restore-test
# MinIO garde 14 jours de sauvegardes (règle posée par kafka/minio/init.sh).
set -eu

: "${PGHOST:?}" "${PGUSER:?}" "${PGPASSWORD:?}" "${PGDATABASE:?}" "${S3_ACCESS_KEY:?}" "${S3_SECRET_KEY:?}"
S3="${S3_ENDPOINT:-http://minio:9000}/backups/postgres"
TEST_DB=market_restore_test
WORK=/tmp/backup

s3() {  # s3 put|get <fichier> <objet>
  if [ "$1" = put ]; then set -- -T "$2" "$S3/$3"; else set -- -o "$2" "$S3/$3"; fi
  curl -sSf --aws-sigv4 "aws:amz:us-east-1:s3" --user "$S3_ACCESS_KEY:$S3_SECRET_KEY" "$@"
}

log() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) backup $*"; }

backup() {
  mkdir -p "$WORK"
  name="market-$(date -u +%Y%m%dT%H%M%SZ).dump"
  pg_dump --format=custom --compress=6 --file="$WORK/$name" "$PGDATABASE"
  s3 put "$WORK/$name" "$name"
  s3 put "$WORK/$name" latest.dump
  log "OK $name ($(du -h "$WORK/$name" | cut -f1)) -> backups/postgres/"
  rm -f "$WORK/$name"
}

# nombre de lignes de chaque table (hors partitions filles, comptées avec leur table mère)
counts() {
  psql -d "$1" -AtF ' ' -c "
    SELECT format('%s.%s', n.nspname, c.relname)
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition
      AND n.nspname IN ('auth', 'orders', 'inventory', 'payments', 'analytics')
    ORDER BY 1" |
  while read -r table; do
    echo "$table $(psql -d "$1" -Atc "SELECT count(*) FROM $table")"
  done
}

restore_test() {
  mkdir -p "$WORK"
  s3 get "$WORK/latest.dump" latest.dump
  psql -d postgres -qc "DROP DATABASE IF EXISTS $TEST_DB" -c "CREATE DATABASE $TEST_DB"
  start=$(date +%s)
  pg_restore --dbname="$TEST_DB" --no-owner --exit-on-error "$WORK/latest.dump"
  took=$(( $(date +%s) - start ))
  counts "$PGDATABASE" > "$WORK/live.txt"
  counts "$TEST_DB" > "$WORK/restored.txt"
  psql -d postgres -qc "DROP DATABASE $TEST_DB"
  rm -f "$WORK/latest.dump"
  # les tables analytics bougent en continu (Spark) : un écart y est normal entre la sauvegarde et le test
  diff_services=$(diff "$WORK/live.txt" "$WORK/restored.txt" | grep '^[<>]' | grep -v ' analytics\.' || true)
  log "restauration en ${took}s, $(wc -l < "$WORK/restored.txt") tables comparées"
  if [ -n "$diff_services" ]; then
    log "ÉCHEC : tables des services différentes"; echo "$diff_services"; return 1
  fi
  log "OK : tables des services identiques à la base réelle"
}

loop() {
  while true; do
    now=$(date -u +%s)
    next=$(date -u -d "@$(( now - now % 86400 + ${BACKUP_HOUR:-1} * 3600 ))" +%s)
    [ "$next" -le "$now" ] && next=$(( next + 86400 ))
    log "prochaine sauvegarde : $(date -u -d "@$next" +%Y-%m-%dT%H:%MZ)"
    sleep $(( next - now ))
    backup && restore_test || log "ÉCHEC, nouvel essai à la prochaine échéance"
  done
}

case "${1:-loop}" in
  backup) backup ;;
  restore-test) restore_test ;;
  loop) loop ;;
  *) echo "usage: backup.sh backup|restore-test|loop" >&2; exit 2 ;;
esac
