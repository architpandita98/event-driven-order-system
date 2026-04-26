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
- `payment-service` logs payment processing and persists the record to H2
- `notification-service` logs a notification event

## Troubleshooting

- If services fail to connect to Kafka, verify Docker containers are healthy and `localhost:9092` is reachable.
- If messages are not consumed, ensure all services use topic `orders-events` and unique consumer group IDs.
- If deserialization fails, verify all services depend on `common-lib` and use `JsonDeserializer` with trusted packages.
