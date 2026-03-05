# Transactional Outbox Log Based (with Debezium)

Demonstration of the Transactional Outbox pattern with CDC via Debezium, Kafka, and a Go consumer.
The demonstrated flow is:

Api Call + fake order -> Database -> WAL -> Debezium -> Kafka -> Consumer -> DB validation + fake payment

## Stack

- Go 1.22+
- PostgreSQL 15
- Kafka + Zookeeper
- Debezium (Kafka Connect)

## Overview

- API creates order and outbox in the same transaction.
- Debezium (SMT Outbox Event Router) publishes to `outbox.<type>` topics.
- Consumer reads `outbox.order.created`, validates the order in the DB, and writes a `SUCCESS` payment.

## How to run

1) Start the environment and register the connector:

```bash
./setup.sh
```

2) Create an order:

Open and run the request in [create_order.http](create_order.http).

3) View application logs:

`setup.sh` already runs `docker compose logs -f app`.

## Kafka topics

With SMT enabled:

- `outbox.order.created`

## Table structure

The database starts with:

- `orders`
- `outbox`
- `payments`

See [init.sql](init.sql).

## Debezium logs (optional)

To see WAL reading logs:

```bash
DEBUG_DEBEZIUM_LOGS=1 ./setup.sh
```

## Heartbeat (optional)

Enabled by default. To disable:

```bash
ENABLE_DEBEZIUM_HEARTBEAT=0 ./setup.sh
```

## Full reset (recreate DB)

```bash
docker compose down -v
./setup.sh
```

## Notes

- The app configuration is hardcoded to simplify the demonstration.
- The connector is recreated on each `setup.sh` run.
