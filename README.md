# TickStream

A real-time crypto market-data platform, built as a DevOps portfolio project: Kafka, Spring Boot,
Docker, GitHub Actions, Terraform on Azure, AKS with Helm, and Prometheus/Grafana.

```
Coinbase WebSocket → ingest-service → Kafka "ticks" → processor-service (candles → Postgres; alerts → Kafka "alerts")
                                                    → REST + WebSocket API → React dashboard
```

## Status

| Phase | Scope | State |
|---|---|---|
| 1 | Local stack with Docker Compose | In progress: ingest-service + Kafka done |
| 2 | CI with GitHub Actions | Planned |
| 3 | Terraform on Azure | Planned |
| 4 | Deploy to AKS with Helm | Planned |
| 5 | Monitoring | Planned |
| 6 | Private AKS + Ansible-managed runner | Planned |

## Run it locally

Requirements: Docker with Compose v2. Java 21 only if you want to build outside Docker.

```bash
docker compose up -d --build

# Health and metrics of the ingest service
curl localhost:8081/actuator/health
curl -s localhost:8081/actuator/prometheus | grep tickstream_

# Watch live ticks arriving in Kafka
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic ticks --formatter-property print.key=true

docker compose down
```

## Services

| Service | Port | Description |
|---|---|---|
| kafka | 9094 (host) | Single-node Kafka 4.4 in KRaft mode (no ZooKeeper) |
| kafka-init | – | One-shot job that creates the `ticks` and `alerts` topics |
| ingest-service | 8081 | Spring Boot 4 / Java 21. Streams Coinbase ticker data into Kafka |
