#!/bin/bash
# Generates a self-signed TLS certificate (encryption in transit, section 12),
# then starts either Patroni or plain PostgreSQL.
set -e

CERT_DIR=/etc/ssl/safenest
mkdir -p "$CERT_DIR"
if [ ! -f "$CERT_DIR/server.crt" ]; then
  openssl req -new -x509 -days 365 -nodes -text \
    -out "$CERT_DIR/server.crt" -keyout "$CERT_DIR/server.key" \
    -subj "/CN=${HOSTNAME}/O=SafeNest Cloud" 2>/dev/null
fi
chown postgres:postgres "$CERT_DIR"/server.crt "$CERT_DIR"/server.key
chmod 600 "$CERT_DIR/server.key"

mkdir -p /var/lib/postgresql/data
chown postgres:postgres /var/lib/postgresql/data

if [ "${ROLE:-plain}" = "patroni" ]; then
  # Patroni refuses to start if PGDATA permissions are wrong
  [ -d /var/lib/postgresql/data/pgdata ] && chmod 700 /var/lib/postgresql/data/pgdata
  exec gosu postgres /opt/patroni/bin/patroni /etc/patroni.yml
fi

exec docker-entrypoint.sh "$@" \
  -c ssl=on \
  -c ssl_cert_file="$CERT_DIR/server.crt" \
  -c ssl_key_file="$CERT_DIR/server.key"
