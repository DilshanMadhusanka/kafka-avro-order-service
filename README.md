# Kafka Order Processing System


A Kafka-based system for producing and consuming order messages using Avro serialization.  
Supports real-time price aggregation, retry handling for temporary failures, and a Dead Letter Queue (DLQ) for permanently failed messages.

---

## 🚀 Features

### ✔ **Services**
- **common-library** – Shared models and utilities (e.g., `Order` class)
- **producer-service** – Publishes order messages to Kafka
- **consumer-service** – Consumes messages, maintains statistics, handles retry and DLQ

### ✔ **Order Producer**
- Publishes order messages to `topic-orders`
- Uses **Avro serialization**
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
  "namespace": "com.kafka.common_libraries.model",
  "fields": [
    { "name": "orderId", "type": "string" },
    { "name": "product", "type": "string" },
    { "name": "price", "type": "float" }
  ]
}
```

## 🧪 Sample Test Data (Postman)


### Produce Order:

```json
POST http://localhost:8181/order
```

### Normal message 

```json
{
  "orderId": "ORD-1001",
  "product": "Laptop",
  "price": 145000.50
}
```

### Failing message (to test retry + DLQ) 

```json
{
  "orderId": "01",
  "product": "FAIL",
  "price": 160.0
}
```

### Get Stats:

```json
GET http://localhost:8281/stats
```
### Sample response after normal messages 

```json
{
  "totalPrice": 480.0,
  "totalOrders": 3,
  "runningAverage": 160.0
}
```

## 🐱 Project Setup
### 1. Clone the repository

```
git clone https://github.com/DilshanMadhusanka/kafka-avro-order-service.git

```

### 2. Start Kafka Infrastructure ( 🐳 Docker Setup )
The system can be run locally using Docker Compose:

 - Zookeeper
 - Kafka Broker
 - Schema Registry
 - Kafka UI (optional for monitoring)


```json
docker-compose up -d
```

### 3. Build and run services

```
# Build all Maven projects
./mvnw clean install

# Run producer-service
cd producer-service
./mvnw spring-boot:run

# Run consumer-service
cd ../consumer-service
./mvnw spring-boot:run
```


### 🛑 Stopping the Project

After testing or when you want to shut down the system, stop all Docker services using:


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

## ⚡ Notes

 - DLQ topic is explicitly created in KafkaConsumerConfig as topic-orders-dlq.
 - Messages with "product": "FAIL" simulate failures and test DLQ functionality.
 - Running average and total orders are only calculated for successfully processed messages.



