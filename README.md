# Real-Time Data Synchronization Pipeline

![Docker Compose](https://img.shields.io/badge/Docker%20Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-316192?style=for-the-badge&logo=postgresql&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-4EA94B?style=for-the-badge&logo=mongodb&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![Node.js](https://img.shields.io/badge/Node.js-43853D?style=for-the-badge&logo=node.js&logoColor=white)

An industry-grade, event-driven Change Data Capture (CDC) pipeline designed to synchronize data in real-time between a primary relational database (PostgreSQL) and a NoSQL read model (MongoDB). This project implements the Command Query Responsibility Segregation (CQRS) pattern at the infrastructure level, decoupled via Apache Kafka and Debezium.

## 🏗 Architecture

The system consists of two microservices and a robust data streaming infrastructure:

```mermaid
graph LR
    subgraph "Write Side"
        WS(Write Service) -->|POST/PUT/DELETE| PG[(PostgreSQL)]
    end

    subgraph "Event Streaming"
        PG -.->|WAL Replication| DBZ[Debezium Connector]
        DBZ -->|JSON Payload| KFK[Apache Kafka]
    end

    subgraph "Read Side"
        KFK -.->|Consumer Group| RS(Read Service)
        RS -->|Idempotent Updates| MG[(MongoDB)]
        Client -->|GET /search| RS
    end
```

- **PostgreSQL**: The primary OLTP database configured with logical replication (`wal_level=logical`).
- **Debezium**: Captures row-level changes (Inserts, Updates, Deletes) from PostgreSQL's Write-Ahead Log (WAL) and streams them to Kafka.
- **Apache Kafka**: Highly available message broker handling the event stream, ensuring ordered and at-least-once delivery.
- **MongoDB**: A denormalized read model optimized for complex queries and text search.
- **Write Service**: Handles all write operations and enforces business logic before persisting to PostgreSQL.
- **Read Service**: Consumes change events, maintains the MongoDB read model idempotently, and serves read-heavy API requests.

## ✨ Features

- **Real-Time CDC**: Millisecond-latency synchronization between disparate databases.
- **Idempotent Consumers**: Fault-tolerant processing that safely handles duplicate event deliveries using Log Sequence Numbers (LSN).
- **Soft Deletes & Tombstones**: Comprehensive delete handling ensuring referential integrity and log compaction compatibility.
- **Event-Driven CQRS**: Complete decoupling of write and read operations allowing independent scaling.
- **Containerized Infrastructure**: Fully reproducible local environment orchestrated via Docker Compose.

---

## 🚀 Getting Started

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/)
- [Docker Compose](https://docs.docker.com/compose/install/)
- `curl` or a REST client like Postman (for testing)

### Installation & Setup

1. **Clone the repository and configure environments:**
   ```bash
   cp .env.example .env
   ```

2. **Start the Infrastructure:**
   Spin up all services (PostgreSQL, MongoDB, Zookeeper, Kafka, Kafka Connect, and the microservices).
   ```bash
   docker-compose up -d --build
   ```
   > **Note:** Initial startup may take a few minutes as Kafka and Zookeeper elect leaders and microservices compile. Wait until `docker-compose ps` shows all services as `healthy`.

3. **Register the Debezium Connector:**
   Once Kafka Connect (`connect`) is healthy, execute the setup script to register the PostgreSQL connector:
   ```bash
   chmod +x setup-debezium.sh
   ./setup-debezium.sh
   ```
   *If on Windows, you can run `bash ./setup-debezium.sh` or manually execute the POST request inside the script.*

---

## 📖 API Documentation

### Write Service (Port `8080`)

Manages the primary data source (PostgreSQL).

#### 1. Create a Product
```bash
curl -X POST http://localhost:8080/api/products \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Wireless Keyboard",
    "price": 49.99,
    "category": "Electronics",
    "stock": 100
  }'
```
**Response (201 Created)**

#### 2. Update a Product
```bash
# Replace 1 with the actual product ID
curl -X PUT http://localhost:8080/api/products/1 \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Wireless Keyboard Pro",
    "price": 59.99,
    "category": "Electronics",
    "stock": 85
  }'
```
**Response (200 OK)**

#### 3. Soft Delete a Product
```bash
# Replace 1 with the actual product ID
curl -X DELETE http://localhost:8080/api/products/1
```
**Response (204 No Content)** - Sets the `deleted_at` timestamp.

---

### Read Service (Port `8081`)

Serves the read model (MongoDB) and manages the Kafka consumer.

#### 1. Search Products
Performs a full-text search across product names and categories.
```bash
curl -X GET "http://localhost:8081/api/products/search?query=Keyboard"
```
**Response (200 OK):** Returns an array of matched products.

#### 2. Get Products by Category
```bash
curl -X GET http://localhost:8081/api/products/category/Electronics
```
**Response (200 OK):** Returns an array of products in the specified category.

#### 3. Get Sync Status
Monitors the health and metrics of the Kafka consumer.
```bash
curl -X GET http://localhost:8081/api/sync/status
```
**Response (200 OK):**
```json
{
  "consumerLag": 0,
  "lastProcessedOffset": 42,
  "totalEventsProcessed": 43
}
```

#### 4. Reset Consumer Offset
Forces the consumer to replay all events from the beginning of the topic, completely rebuilding the read model.
```bash
curl -X POST http://localhost:8081/api/sync/reset
```
**Response (202 Accepted)**

---

## 🛠 Troubleshooting & Operations

- **Connector Failing to Start**: Check the connect logs (`docker-compose logs connect`). Ensure `wal_level` is set to `logical` in PostgreSQL.
- **Data Not Syncing**: Use `docker-compose logs read-service` to check if the consumer is connected and processing events. Ensure the Debezium connector is registered properly by checking `http://localhost:8083/connectors`.
- **Duplicate Data in MongoDB**: The Read Service uses the Debezium `lsn` (Log Sequence Number) to ensure idempotency. If duplicates appear, verify that the consumer's LSN check is functioning properly against the `_id`/`id` index.

---
*Designed for robust, real-time data integration architectures.*
