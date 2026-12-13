# TickStream

A real-time crypto market-data platform, built as a DevOps portfolio project: Spring Boot, Docker,
GitHub Actions, Terraform on Azure, Azure Event Hubs, AKS with Helm, and Prometheus/Grafana.

```
Coinbase WebSocket → ingest-service → "ticks" stream → processor-service (candles → Postgres; alerts → "alerts" stream)
                                                       → REST + WebSocket API → React dashboard
```

The services use the **Kafka protocol**. In Azure the stream is **Azure Event Hubs** (managed);
locally a single Kafka container stands in for it. Switching between them is configuration only
(bootstrap address and credentials), so the same image runs in both places.

## Status

| Phase | Scope | State |
|---|---|---|
| 1 | Local stack with Docker Compose | In progress: ingest-service + local stream done |
| 2 | CI with GitHub Actions | Planned |
| 3 | Terraform on Azure (incl. Event Hubs) | Planned |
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
| kafka | 9094 (host) | Single-node Kafka 4.4 in KRaft mode: local stand-in for Azure Event Hubs |
| kafka-init | – | One-shot job that creates the `ticks` and `alerts` topics |
| ingest-service | 8081 | Spring Boot 4 / Java 21. Streams Coinbase ticker data into the `ticks` stream |
