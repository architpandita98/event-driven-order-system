# Event-Driven Order System

A distributed microservices application built with **Java 17**, **Spring Boot**, and **Apache Kafka**. Order events are published by `order-service` and consumed independently by `payment-service` and `notification-service` using dedicated consumer groups — enabling fully decoupled, asynchronous processing.

`payment-service` uses **Redis** to cache processed order statuses, avoiding redundant H2 database writes on duplicate/retry events. The entire stack is **containerized with Docker Compose** and **deployed on AWS EC2**.

---

## Architecture

```
                          ┌─────────────────────────┐
                          │      Apache Kafka        │
  ┌───────────────┐       │   topic: orders-events   │       ┌──────────────────────┐
  │ order-service │──────▶│                          │──────▶│  payment-service     │
  │  :8080        │       │                          │       │  consumer-group-1    │
  └───────────────┘       │                          │       │  Redis cache + H2 DB │
                          │                          │       └──────────────────────┘
                          │                          │
                          │                          │       ┌──────────────────────┐
                          │                          │──────▶│ notification-service │
                          └─────────────────────────┘       │  consumer-group-2    │
                                                            │  logs notification   │
                                                            └──────────────────────┘
```

- `order-service` exposes a REST endpoint and publishes `OrderEvent` JSON to Kafka
- `payment-service` consumes events, checks Redis cache before writing to H2 DB
- `notification-service` consumes events independently and logs a notification
- Kafka + Zookeeper + Redis run via Docker Compose

---

## Tech Stack

| Layer | Technology |
|---|---|
| Language | Java 17 |
| Framework | Spring Boot 3 |
| Messaging | Apache Kafka |
| Caching | Redis 7 |
| Database | H2 (in-memory) |
| Containerization | Docker + Docker Compose |
| Deployment | AWS EC2 (Ubuntu 22.04, t2.micro) |
| Build Tool | Maven 3.9+ (multi-module) |

---

## Prerequisites

- Java 17
- Maven 3.9+
- Docker + Docker Compose

---

## Getting Started

### 1. Clone the repository

```bash
git clone https://github.com/<your-username>/event-driven-order-system
cd event-driven-order-system
```

### 2. Start infrastructure (Kafka + Zookeeper + Redis)

```bash
docker compose up -d
```

Verify containers are healthy:

```bash
docker ps
```

You should see `kafka`, `zookeeper`, and `redis` all running.

### 3. Build the project

```bash
mvn clean package -DskipTests
```

### 4. Run all three services

Open three terminals and run each service:

```bash
# Terminal 1
mvn -pl order-service spring-boot:run

# Terminal 2
mvn -pl payment-service spring-boot:run

# Terminal 3
mvn -pl notification-service spring-boot:run
```

---

## Testing the Flow

### Create an order

```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"userId": "user1", "amount": 100}'
```

### Expected behaviour

1. `order-service` publishes `OrderEvent` to topic `orders-events`
2. `payment-service` checks Redis — cache miss on first request → saves to H2 → stores status in Redis (TTL: 10 min)
3. `notification-service` logs the notification event
4. Send the **same request again** → `payment-service` logs `Cache hit — skipping DB write` (Redis working)

### Verify Redis cache

```bash
docker exec -it redis redis-cli
> GET order:<orderId>
# Returns "PROCESSED" if cached
```

### Verify Kafka messages

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic orders-events \
  --from-beginning \
  --property print.key=true \
  --property print.value=true
```

---

## Project Structure

```
event-driven-order-system/
├── docker-compose.yml
├── pom.xml                     # parent pom (multi-module)
├── common-lib/                 # shared OrderEvent model
│   └── src/
├── order-service/              # REST API + Kafka producer  :8080
│   └── src/
├── payment-service/            # Kafka consumer + Redis + H2  :8081
│   └── src/
└── notification-service/       # Kafka consumer + logging  :8082
    └── src/
```

---

## Docker Compose

```yaml
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181

  kafka:
    image: confluentinc/cp-kafka:7.4.0
    ports:
      - "9092:9092"
    depends_on:
      - zookeeper
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
```

---

## Deployment — AWS EC2

The application is deployed on an AWS EC2 `t2.micro` instance (Ubuntu 22.04, Free Tier).

### Steps to replicate

```bash
# 1. SSH into EC2
ssh -i your-key.pem ubuntu@<EC2-PUBLIC-IP>

# 2. Install dependencies
sudo apt update
sudo apt install -y docker.io docker-compose maven git
sudo usermod -aG docker ubuntu
newgrp docker

# 3. Clone and build
git clone https://github.com/<your-username>/event-driven-order-system
cd event-driven-order-system
mvn clean package -DskipTests

# 4. Start infrastructure
docker compose up -d

# 5. Run services (backgrounded)
mvn -pl order-service spring-boot:run &
mvn -pl payment-service spring-boot:run &
mvn -pl notification-service spring-boot:run &
```

### Test from your local machine

```bash
curl -X POST http://<EC2-PUBLIC-IP>:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"userId": "user1", "amount": 100}'
```

> Make sure EC2 Security Group allows inbound traffic on ports **8080**, **8081**, **8082**.

---

## Troubleshooting

| Issue | Fix |
|---|---|
| Services fail to connect to Kafka | Run `docker ps` — verify kafka and zookeeper containers are healthy. Check `localhost:9092` is reachable. |
| Messages not consumed | Confirm all services use topic `orders-events` and each has a unique `group.id` in `application.properties`. |
| Deserialization error | Verify all services depend on `common-lib` and configure `JsonDeserializer` with `trusted.packages=*`. |
| Redis connection refused | Confirm Redis container is running: `docker exec -it redis redis-cli ping` should return `PONG`. |
| EC2 port not reachable | Check EC2 Security Group inbound rules — add port 8080 for `0.0.0.0/0`. |

---

## Resume Bullets

> For reference — what this project demonstrates:

- Designed and developed a distributed microservices system where `order-service` publishes `OrderEvent` JSON messages to a Kafka topic consumed independently by `payment-service` (persists to H2 DB) and `notification-service` using dedicated consumer groups, ensuring fully decoupled service boundaries.
- Integrated Redis caching in `payment-service` to skip redundant H2 writes on duplicate/retry events; containerized full stack (Kafka, Zookeeper, Redis) with Docker Compose and deployed on AWS EC2.


=========
# Event-Driven Order System

A Kafka-based microservices sample with four Maven modules:

- `common-lib`: shared `OrderEvent` contract
- `order-service`: REST API that publishes order events
- `payment-service`: consumes events and stores payment result
- `notification-service`: consumes events and logs notifications

## Architecture

`order-service` publishes `OrderEvent` JSON messages to Kafka topic `orders-events`.
Both `payment-service` and `notification-service` consume the same topic using separate consumer groups.

## Prerequisites

- Java 17
- Maven 3.9+
- Docker + Docker Compose

## Start Kafka

```bash
docker compose up -d
```

Run this from the `event-driven-order-system` directory.

## Build the Project

```bash
mvn clean package
```

If dependencies are already downloaded and you want to skip tests:

```bash
mvn clean package -DskipTests
```

## Run Services

Open three terminals and run:

```bash
mvn -pl order-service spring-boot:run
mvn -pl payment-service spring-boot:run
mvn -pl notification-service spring-boot:run
```

## Test Flow

Create an order:

```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"userId":"user1","amount":1}'
```

Expected behavior:

- `order-service` publishes to topic `orders-events`
  <img width="1418" height="711" alt="Screenshot 2026-04-27 at 1 52 58 AM" src="https://github.com/user-attachments/assets/929c955d-7b0e-4005-a89d-7da0e6af3af0" />
- 'kafka logs'
  Run this command: docker exec -it kafka kafka-console-consumer \
                  --bootstrap-server localhost:9092 \
                  --topic orders-events \
                  --from-beginning \
                  --property print.key=true \
                  --property print.value=true \
                  --property value.deserializer=org.apache.kafka.common.serialization.StringDeserializer
  <img width="1462" height="845" alt="Screenshot 2026-04-27 at 1 56 41 AM" src="https://github.com/user-attachments/assets/ed4dfdcc-8635-4ccc-abe3-1431703aa90f" />

  
- `payment-service` logs payment processing and persists the record to H2
   <img width="1418" height="711" alt="Screenshot 2026-04-27 at 1 54 57 AM" src="https://github.com/user-attachments/assets/59ffb448-ae3d-42ae-9a09-5b816f21a979" />
   <img width="2560" height="1440" alt="Screenshot 2026-04-27 at 2 15 38 AM" src="https://github.com/user-attachments/assets/6b2721bb-cd4f-4467-afc8-153f4d0896e1" />


- `notification-service` logs a notification event

## Troubleshooting

- If services fail to connect to Kafka, verify Docker containers are healthy and `localhost:9092` is reachable.
- If messages are not consumed, ensure all services use topic `orders-events` and unique consumer group IDs.
- If deserialization fails, verify all services depend on `common-lib` and use `JsonDeserializer` with trusted packages.
