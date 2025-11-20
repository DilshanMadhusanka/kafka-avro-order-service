# Kafka Order Processing System

A Kafka-based system for producing and consuming order messages using Avro serialization.  
Supports real-time price aggregation, retry handling for temporary failures, and a Dead Letter Queue (DLQ) for permanently failed messages.

---

## 🚀 Features

### ✔ **Order Producer**
- Publishes order messages to `topic-orders`
- Uses **Avro serialization** (`order.avsc`)
- Sends validated messages to Kafka

### ✔ **Order Consumer**
- Consumes messages from Kafka using **Avro deserializer**
- Maintains a **running average of product prices**
- Handles **retry logic** for temporary failures
- Sends permanently failed messages to **DLQ** (`topic-orders-dlq`)

### ✔ **Schema Registry**
- Stores and manages Avro schemas
- Ensures compatibility between producer and consumer

---

## 📦 Order Message Schema (`order.avsc`)

```json
{
  "type": "record",
  "name": "Order",
  "namespace": "com.kafka.kafka_schema_registry.model",
  "fields": [
    { "name": "orderId", "type": "string" },
    { "name": "product", "type": "string" },
    { "name": "price", "type": "float" }
  ]
}
```

## 🧪 Sample Test Data (Postman)

```json
{
  "orderId": "ORD-1001",
  "product": "Laptop",
  "price": 145000.50
}
```

## Endpoint example:

```json
POST http://localhost:8181/order
```

## 🐳 Docker Setup

The system can be run locally using Docker Compose:

 - Zookeeper
 - Kafka Broker
 - Schema Registry
 - Kafka UI (optional for monitoring)

### Start all services:

```json
docker-compose up -d
```
### Stop all services:

```json
docker-compose down
```

## 📘 Technologies Used

 - Apache Kafka
 - Spring Boot
 - Apache Avro
 - Confluent Schema Registry
 - Docker / Docker Compose
 - Java 17





