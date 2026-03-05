#!/usr/bin/env bash
set -euo pipefail

wait_for() {
  local name="$1"
  local cmd="$2"

  echo "waiting ${name}..."
  until eval "${cmd}" >/dev/null 2>&1; do
    sleep 1
  done
}

docker compose up -d --build

wait_for "Postgres" "docker compose exec -T postgres pg_isready -U postgres"
wait_for "Kafka" "docker compose exec -T kafka bash -c 'echo > /dev/tcp/localhost/9092'"
wait_for "Debezium Connect" "curl -s http://localhost:8083/connectors"

if [[ "${DEBUG_DEBEZIUM_LOGS:-0}" == "1" ]]; then
  curl -s -X PUT http://localhost:8083/admin/loggers/io.debezium.connector.postgresql \
    -H "Content-Type: application/json" \
    -d '{"level":"DEBUG"}' >/dev/null
  curl -s -X PUT http://localhost:8083/admin/loggers/io.debezium.pipeline \
    -H "Content-Type: application/json" \
    -d '{"level":"DEBUG"}' >/dev/null
  curl -s -X PUT http://localhost:8083/admin/loggers/io.debezium.connector.common \
    -H "Content-Type: application/json" \
    -d '{"level":"DEBUG"}' >/dev/null
fi

echo "debezium connector setup..."

curl -s -X DELETE http://localhost:8083/connectors/outbox-connector >/dev/null || true
sleep 1

TOMBSTONES_LINE='  "tombstones.on.delete": "false"'
HEARTBEAT_CONFIG=""
if [[ "${ENABLE_DEBEZIUM_HEARTBEAT:-1}" == "1" ]]; then
  TOMBSTONES_LINE='  "tombstones.on.delete": "false",'
  HEARTBEAT_CONFIG=$'  "heartbeat.interval.ms": "5000",\n  "heartbeat.action.query": "SELECT 1",'
fi

curl -s -X PUT http://localhost:8083/connectors/outbox-connector/config \
  -H "Content-Type: application/json" \
  -d @- <<EOF
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "database.hostname": "postgres",
  "database.port": "5432",
  "database.user": "postgres",
  "database.password": "postgres",
  "database.dbname": "orders",
  "database.server.name": "dbserver1",
  "topic.prefix": "dbserver1",
  "table.include.list": "public.outbox",
  "transforms": "outbox",
  "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
  "transforms.outbox.table.field.event.id": "id",
  "transforms.outbox.table.field.event.key": "aggregate_id",
  "transforms.outbox.table.field.event.type": "type",
  "transforms.outbox.table.field.event.payload": "payload",
  "transforms.outbox.route.by.field": "type",
  "transforms.outbox.route.topic.replacement": "outbox.\${routedByValue}",
  "transforms.outbox.route.tombstone.on.empty.payload": "false",
  "plugin.name": "pgoutput",
  "slot.name": "debezium_outbox",
  "publication.name": "debezium_publication",
${TOMBSTONES_LINE}
${HEARTBEAT_CONFIG}
  "key.converter": "org.apache.kafka.connect.json.JsonConverter",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter",
  "key.converter.schemas.enable": "false",
  "value.converter.schemas.enable": "false"
}
EOF

echo ""
echo "application logs..."
docker compose logs -f app
