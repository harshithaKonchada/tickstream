# 1. Use Azure Event Hubs instead of running Kafka ourselves

Date: 2026-12-13
Status: Accepted

## Context

TickStream needs an event stream between ingest-service and its consumers. Prices arrive in bursts,
and two independent consumers (candle building and alert checking) read the same data at their own pace.
The volume is small: a few messages per second across three crypto pairs.

The project runs on a personal Azure subscription with a budget of ₹2,500 per month,
so cost must stay low and predictable.

Options considered:

- **Run Kafka ourselves on AKS (Strimzi).** Full control and hands-on experience with a stateful
  system on Kubernetes. But each broker needs roughly 1–2 GB of memory, which could force bigger
  or extra AKS nodes. That means higher, less predictable cost, plus upgrades, storage and recovery
  to operate. At this volume, that effort isn't justified.
- **Azure Event Hubs.** Azure's managed streaming service. It speaks the Kafka protocol, so the
  services can use it without code changes. The Basic tier has no Kafka endpoint, so the Standard
  tier is needed, which is billed per hour even when idle.
- **Azure Service Bus.** A message broker for commands and notifications. A message is removed once
  it's handled, and there is no replay, so it doesn't fit a price stream read by several consumers.

## Decision

Use **Azure Event Hubs (Standard tier)** as the event stream in Azure.

- The services keep using the **Kafka protocol**. Moving between brokers is configuration only
  (bootstrap address and credentials), with no code changes.
- Local development keeps a **single Kafka container** in Docker Compose as a stand-in for
  Event Hubs. It is free, works offline and needs no Azure credentials.
- Event Hubs is created with Terraform in Phase 3. The services connect to it in Phase 4.

## Consequences

Better:

- Managed by Microsoft: no brokers, disks or upgrades to run.
- Predictable cost, and no extra cluster capacity for Kafka.
- Azure-native: Terraform, managed identity and Private Endpoints fit the rest of the platform.

Worse, or now required:

- Standard tier is billed hourly even when idle, so the namespace must be **destroyed when not working**.
- The local Kafka stand-in is not identical to Event Hubs (authentication, quotas, a few unsupported
  Kafka features). A **smoke test after each Azure deployment** must check health, that ticks arrive,
  and consumer lag.
- Consumer lag in Phase 5 comes from **Azure Monitor** instead of standard Kafka tooling.
- No hands-on experience operating a stateful broker on Kubernetes. Accepted for this project.
- Some Azure lock-in, reduced by keeping the Kafka protocol: moving to any Kafka service later is
  a configuration change.
