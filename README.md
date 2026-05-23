# Real-Time Food Delivery — Confluent Kafka + Spring Boot

End-to-end, production-style Kafka project simulating a food delivery system.

## Stack
- Confluent Platform (Kafka, Zookeeper, Schema Registry, ksqlDB, Control Center) via Docker Compose
- Spring Boot 3.2 (Java 17): Producer, Consumer, Kafka Streams app
- JSON Schema via Confluent Schema Registry
- Retry + Dead Letter Topic (DLT)
- REST API to trigger order events
- Tuned producer/consumer/streams config (acks=all, idempotence, partitions, retries)

## Folder Structure
```
kafka-food-delivery/
├── docker/
│   └── docker-compose.yml
├── schemas/
│   └── order.schema.json
├── ksqldb/
│   └── queries.sql
├── producer/                      # Spring Boot — REST + Kafka producer
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/example/producer/
│       │   ├── ProducerApplication.java
│       │   ├── config/KafkaProducerConfig.java
│       │   ├── controller/OrderController.java
│       │   ├── model/Order.java
│       │   └── service/OrderProducerService.java
│       └── resources/application.yml
├── consumer/                      # Spring Boot — Kafka consumer + DLT
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/example/consumer/
│       │   ├── ConsumerApplication.java
│       │   ├── config/KafkaConsumerConfig.java
│       │   ├── model/Order.java
│       │   └── service/OrderConsumerService.java
│       └── resources/application.yml
├── streams/                       # Kafka Streams — fraud + high-value
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/example/streams/
│       │   ├── StreamsApplication.java
│       │   └── OrderProcessingTopology.java
│       └── resources/application.yml
└── README.md
```

## Topics
| Topic | Purpose | Partitions |
|---|---|---|
| `orders` | All incoming orders | 3 |
| `orders.high-value` | amount > 1000 | 3 |
| `orders.fraud` | >3 orders/user in 2 min | 3 |
| `orders.DLT` | Dead-letter (consumer failures) | 3 |

---

## Step-by-Step: How to Run

### 1. Start Confluent Platform
```bash
cd docker
docker compose up -d
# Wait ~60s for Control Center at http://localhost:9021
```

### 2. Create topics
```bash
docker exec -it broker kafka-topics --create --topic orders            --bootstrap-server broker:29092 --partitions 3 --replication-factor 1
docker exec -it broker kafka-topics --create --topic orders.high-value --bootstrap-server broker:29092 --partitions 3 --replication-factor 1
docker exec -it broker kafka-topics --create --topic orders.fraud     --bootstrap-server broker:29092 --partitions 3 --replication-factor 1
docker exec -it broker kafka-topics --create --topic orders.DLT       --bootstrap-server broker:29092 --partitions 3 --replication-factor 1
```

### 3. Register JSON schema (optional, for Schema Registry)
```bash
curl -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json"   --data @schemas/order.schema.json   http://localhost:8081/subjects/orders-value/versions
```

### 4. Run Spring Boot apps (in three terminals)
```bash
cd producer && mvn spring-boot:run
cd consumer && mvn spring-boot:run
cd streams  && mvn spring-boot:run
```

### 5. Trigger an order via REST
```bash
curl -X POST http://localhost:8080/api/orders   -H "Content-Type: application/json"   -d '{"orderId":"O-1","userId":"U-1","restaurant":"Pizza Hub","amount":1200,"city":"Mumbai"}'
```
Generate a burst (fraud test):
```bash
for i in {1..5}; do
  curl -X POST http://localhost:8080/api/orders -H "Content-Type: application/json"     -d "{"orderId":"O-$i","userId":"U-99","restaurant":"BK","amount":300,"city":"Delhi"}"
done
```

### 6. ksqlDB queries
```bash
docker exec -it ksqldb-cli ksql http://ksqldb-server:8088
# then paste contents of ksqldb/queries.sql
```

### 7. Monitor
Open Confluent Control Center at **http://localhost:9021** — view topics, throughput, consumer lag, schemas, ksqlDB queries.

---

## Architecture
```
[REST Client] -> [Producer (Spring Boot)] -> [orders topic] ->  +-> [Consumer Service] (logs, retry, DLT)
                                                                +-> [Kafka Streams] -> orders.high-value / orders.fraud
                                                                +-> [ksqlDB] -> totals per restaurant / revenue per city
                                                                +-> [Schema Registry] (JSON schema validation)
                                                                +-> [Control Center] (monitoring)
```

## Production Tuning Notes
- **Producer**: `acks=all`, `enable.idempotence=true`, `retries=Integer.MAX_VALUE`, `max.in.flight=5`, `linger.ms=10`, `compression=snappy`
- **Consumer**: `enable.auto.commit=false`, manual ACK, `isolation.level=read_committed`, `max.poll.records=100`
- **Retry/DLT**: Spring Kafka `DefaultErrorHandler` with `FixedBackOff(2s, 3)` -> `DeadLetterPublishingRecoverer` -> `orders.DLT`
- **Streams**: `processing.guarantee=exactly_once_v2`, `num.stream.threads=2`
