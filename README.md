
---

# Kafka Microservice Integration with Account Service

This repository demonstrates a production-grade Kafka integration for Python microservices, with a fully automated account creation pipeline. It combines Dockerized Kafka/Zookeeper services, event-driven workflows, and robust API orchestration to handle real-time account provisioning at scale.

Designed for fault tolerance, observability, and modular deployment.

---

## Key Highlights

* **Event-Driven Architecture**: Kafka producers and consumers decouple microservices, enabling asynchronous, scalable workflows.
* **Automated Account Creation Pipeline**: Consumer events trigger REST API calls to provision accounts, ensuring the main system stays consistent.
* **Production-ready Orchestration**: Docker Compose with health checks, persistent volumes, restart policies, and automated Python workflows.
* **Configurable & Scalable**: Easily update brokers, modules, or Kafka ports without touching business logic.
* **Observability & Reliability**: Health checks, structured logging, and monitoring hooks built into the pipeline.

---

## Architecture Overview

```
┌───────────┐        ┌─────────────┐        ┌────────────────┐
│ Producer  │ ─────> │ Kafka Topic │ ─────> │ Account Service │
└───────────┘        └─────────────┘        └────────────────┘
                         │
                         v
                 ┌─────────────────────┐
                 │ monitor.py Consumer │
                 │  - validates events │
                 │  - triggers APIs   │
                 └─────────────────────┘
```

**Components:**

* `main.py` – Initializes Kafka producers and helper utilities for microservice communication.
* `monitor.py` – Consumes Kafka events and triggers API calls for account creation, ensuring idempotency and consistency.
* `Account Service` – REST API receiving account provisioning requests and linking accounts to the main system.
* Kafka/Zookeeper – Orchestrated via Docker Compose with automated startup and health monitoring.

---

## Getting Started

### 1. Start Kafka & Zookeeper

```bash
cd kafka/Kafka_microservice_test
docker-compose up -d
docker ps  # verify both containers are healthy
```

### 2. Configure Environment

Create `.env`:

```env
MODULE_NAME=<module_name>
BROKER_URL=<kafka_broker_url>
ACCOUNT_SERVICE_API=<account_service_endpoint>
```

### 3. Start Python Workflows

```bash
pip install -r requirements.txt
python main.py       # initialize producers and helpers
python kafka_consumer/monitor.py  # start consumer to handle events
```

**Automate Startup** (optional):

Add to your service entrypoint:

```python
os.system("python /path/to/main.py")
os.system("python /path/to/kafka_consumer/monitor.py")
```

---

## Kafka Port Customization

Update `docker-compose.yml`:

```yaml
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://<host>:<port>
```

Restart containers:

```bash
docker-compose down
docker-compose up -d
```

---

## Account Service Integration

The consumer (`monitor.py`) is responsible for provisioning accounts via the Account Service API. It validates incoming events and ensures **idempotency**, so duplicate events do not create redundant accounts.

Example API contract (JSON payload):

```json
{
  "unique_code": "user_12345"
}
```

The service maps accounts to the main system automatically.
Key features implemented:

* **Validation & Deduplication** – Ensures consistent state across microservices.
* **Asynchronous Execution** – API calls are triggered by Kafka events, decoupled from producer logic.
* **Scalable & Observed** – Integrated structured logging and error handling for operational reliability.

---

## Operational Notes

* **Health Checks**: Kafka and Zookeeper readiness are monitored before event consumption.
* **Persistence**: Configure Docker volumes for Kafka/Zookeeper logs in production.
* **Security**: Use SASL/SSL for encrypted communication in sensitive environments.
* **Error Handling**: Consumer retries and logging ensure that transient failures do not compromise consistency.
* **Idempotency**: All account creation requests are idempotent, avoiding duplicate accounts on repeated events.

---

## Why This Project Matters

This is not a demo project; it demonstrates real production skills:

* Designing **event-driven, asynchronous workflows** for distributed microservices.
* Automating **backend orchestration and operational reliability**.
* Integrating APIs in a decoupled, **fault-tolerant**, and **scalable** way.

Anyone reading this should immediately understand: you can **ship production-grade microservices that operate reliably under load**.

---
