#!/usr/bin/env bash
set -euo pipefail

action="${1:-}"
database="${PIPELINE_DB_DSN:-}"
backup_dir="${PIPELINE_BACKUP_DIR:-}"

if [[ -z "${database}" || -z "${backup_dir}" ]]; then
  echo "PIPELINE_DB_DSN and PIPELINE_BACKUP_DIR are required" >&2
  exit 2
fi
if [[ "${database}" == ":memory:" ]]; then
  echo "an in-memory database cannot be backed up" >&2
  exit 2
fi

mkdir -p "${backup_dir}"

case "${action}" in
  backup)
    timestamp="$(date -u +%Y%m%dT%H%M%SZ)"
    target="${backup_dir}/pipeline-${timestamp}.db"
    # sqlite3 .backup uses SQLite's online-backup API instead of copying a live
    # WAL database as unrelated files.
    sqlite3 "${database}" ".timeout 5000" ".backup '${target}'"
    shasum -a 256 "${target}" > "${target}.sha256"
    printf 'database=%s\nbackup=%s\ncreated_at=%s\n' "${database}" "${target}" "${timestamp}" > "${target}.meta"
    ;;
  verify)
    backup="${2:?backup file is required}"
    shasum -a 256 -c "${backup}.sha256"
    sqlite3 "${backup}" "PRAGMA integrity_check; SELECT version, checksum FROM schema_migrations ORDER BY version;"
    ;;
  restore-temporary)
    backup="${2:?backup file is required}"
    temporary="${3:?temporary target is required}"
    if [[ -e "${temporary}" ]]; then
      echo "temporary restore target already exists: ${temporary}" >&2
      exit 2
    fi
    shasum -a 256 -c "${backup}.sha256"
    sqlite3 "${backup}" ".backup '${temporary}'"
    sqlite3 "${temporary}" "PRAGMA integrity_check; SELECT COUNT(*) FROM schema_migrations;"
    ;;
  *)
    echo "usage: $0 {backup|verify BACKUP|restore-temporary BACKUP TARGET}" >&2
    exit 2
    ;;
esac
