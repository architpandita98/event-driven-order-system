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
