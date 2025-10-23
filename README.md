# Observability Data Generator - Python

A multi-service FastAPI system designed for testing and demonstrating OTEL-compliant distributed tracing, metrics, and logs. This Python implementation generates realistic telemetry data across multiple communication patterns including REST APIs, synchronous Kafka messaging, database operations, Elasticsearch search operations, and gRPC communication.

**Important Note:** This project specifically uses **synchronous (blocking) libraries** for Kafka, database, Elasticsearch, and gRPC operations with FastAPI to test observability patterns with blocking I/O operations in async contexts. This is intentionally different from typical FastAPI best practices which would use async libraries (aiokafka, asyncpg, elasticsearch-async, grpcio-async, etc.).

## Architecture

The system consists of two microservices that demonstrate different communication patterns:

1. **Gateway Service** (port 9980) - Public-facing FastAPI service with multiple API endpoints, PostgreSQL database, Elasticsearch integration, and gRPC client
2. **Processor Service** (ports 9981, 9090) - Processing service that handles requests from the gateway via REST, Kafka, and gRPC

The services communicate through:
- **Synchronous REST calls** for traditional request-response patterns using httpx
- **Synchronous Kafka messaging** for event-driven communication using confluent-kafka (blocking client)
- **Fire-and-forget patterns** for non-blocking operations with sync Kafka producers
- **Synchronous PostgreSQL operations** using psycopg2 + SQLAlchemy (blocking operations)
- **Synchronous Elasticsearch operations** using elasticsearch-py (blocking client) for document indexing and retrieval
- **Synchronous gRPC calls** using grpcio (blocking client) for high-performance binary protocol communication

## Communication Patterns

### Pattern 1: Synchronous REST Chain
**Endpoint:** `GET /rest-chain`
**Flow:** Gateway → Processor (REST calls with responses)

### Pattern 2: Synchronous Kafka Request-Reply Chain  
**Endpoint:** `GET /kafka-rr`
**Flow:** Gateway → Processor (Kafka messaging with sync request-reply pattern)
**Note:** Uses blocking Kafka client in async endpoints

### Pattern 3: Fire-and-Forget Kafka
**Endpoint:** `GET /kafka-ff`
**Flow:** Gateway → Processor (Kafka messaging without waiting for responses)
**Note:** Uses blocking Kafka producer in async endpoints

### Pattern 4: Database Operations
**Endpoint:** `GET /db-ops`
**Flow:** Gateway → PostgreSQL (Database write followed by read operation)
**Purpose:** Tests database instrumentation, connection pooling, and query tracing
**Note:** Uses blocking database operations (psycopg2/SQLAlchemy sync mode) in async endpoints

### Pattern 5: Elasticsearch Operations
**Endpoint:** `GET /es-ops`
**Flow:** Gateway → Elasticsearch (Document indexing followed by retrieval)
**Purpose:** Tests Elasticsearch instrumentation, document operations, and search query tracing
**Note:** Uses blocking Elasticsearch operations in async endpoints

### Pattern 6: gRPC Communication
**Endpoint:** `GET /grpc`
**Flow:** Gateway → Processor (Synchronous gRPC call with binary protocol)
**Purpose:** Tests gRPC instrumentation, binary protocol tracing, and high-performance RPC communication
**Note:** Uses blocking gRPC calls in async endpoints

## OpenTelemetry Integration

The project is fully instrumented with OpenTelemetry for comprehensive observability:

### Automatic Instrumentation
- **Python Auto-Instrumentation:** Uses OpenTelemetry Python distro for automatic instrumentation
- **Distributed Tracing:** Traces span across all services and communication methods
- **Database Tracing:** Automatic instrumentation of SQLAlchemy and psycopg2 operations
- **Metrics Collection:** Automatic FastAPI, HTTP, Kafka, and database metrics
- **Log Correlation:** Structured logging with trace correlation

### Telemetry Features
- **Cross-service trace propagation** via HTTP headers and Kafka message headers
- **Database query tracing** with SQL statement capture and connection pool monitoring
- **Automatic span creation** for HTTP requests, Kafka producers/consumers, and database operations
- **Error tracking and exception spans**
- **Performance metrics** for all operations including database query times
- **Service topology discovery** through distributed traces

### Test Collector Setup
- **Test Collector:** Local OTLP collector for testing and regression analysis (port 5318)
- **Production Ready:** Configurable endpoints for external observability platforms

## Technology Stack

### Core Technologies
- **Python 3.11** - Runtime environment
- **FastAPI 0.104.1** - Modern async web framework
- **Uvicorn** - ASGI server with async support
- **psycopg2-binary** - Synchronous PostgreSQL driver (deliberately chosen over asyncpg)
- **SQLAlchemy 2.0** - SQL ORM (used in synchronous mode, not async mode)
- **PostgreSQL 15** - Relational database
- **elasticsearch-py 8.11** - Synchronous Elasticsearch client (deliberately chosen over async alternatives)
- **Elasticsearch 8.16.0** - Search and analytics engine
- **grpcio 1.60** - Synchronous gRPC framework (deliberately chosen over grpcio-async)
- **Protocol Buffers** - Binary serialization format for gRPC
- **Confluent Kafka** - High-performance synchronous Kafka client (deliberately chosen over aiokafka)
- **Apache Kafka with KRaft** - Event streaming platform (no Zookeeper)

### Observability Stack
- **OpenTelemetry Python Distro** - Automatic instrumentation
- **OpenTelemetry FastAPI Integration** - Framework-native instrumentation
- **OpenTelemetry Kafka Integration** - Message tracing support for synchronous Kafka operations
- **OpenTelemetry SQLAlchemy/Psycopg2 Integration** - Database query and connection tracing
- **OpenTelemetry Elasticsearch Integration** - Elasticsearch query and document operation tracing
- **OpenTelemetry gRPC Integration** - gRPC client and server instrumentation with metadata propagation
- **OTLP Protocol** - Telemetry data transport
- **Structured JSON Logging** - Log correlation and analysis

### Infrastructure
- **Docker & Docker Compose** - Containerization and orchestration
- **PostgreSQL Container** - Database service with health checks
- **Elasticsearch Container** - Search engine with health checks
- **gRPC Ports** - Binary protocol communication channels
- **Kafka Topics** - Event-driven communication channels
- **Health Checks** - Service availability monitoring

## Prerequisites

- Python 3.11+
- Docker
- Docker Compose
- pip

## Building

Build all services and create Docker images:

```bash
./build.sh
```

This will:
1. Build both FastAPI applications with service-specific dependencies
2. Create Docker images for each service
3. Tag them as `observability/[service-name]-python:1.0.0`
4. Include OpenTelemetry auto-instrumentation in each container

**Note:** Each service has its own `requirements.txt` file optimized for its specific needs:
- `gateway-service/requirements.txt` - Includes httpx, database libs, and all OpenTelemetry instrumentations
- `processor-service/requirements.txt` - Minimal dependencies (only Kafka, FastAPI, and essential instrumentations)

## Running

Start all services with Docker Compose:

```bash
docker-compose up
```

This starts:
- Both microservices with OpenTelemetry auto-instrumentation
- PostgreSQL database with persistent volume
- Elasticsearch cluster (single-node) with persistent volume
- Kafka cluster with KRaft (no Zookeeper)
- Test OpenTelemetry collector for local telemetry capture
- Kafka topic initialization service
- gRPC server on processor-service (port 9090)

Stop all services:

```bash
docker-compose down
```

Remove all data including database volumes:

```bash
docker-compose down -v
```

## API Endpoints

### Gateway Service (Port 9980)

#### 1. Synchronous REST Pattern
```bash
curl http://localhost:9980/rest-chain
```
**Behavior:** Traditional REST chain with synchronous calls and full response propagation using httpx async client.

#### 2. Synchronous Kafka Request-Reply Pattern  
```bash
curl http://localhost:9980/kafka-rr
```
**Behavior:** Uses synchronous Kafka client for inter-service communication but maintains request-reply semantics with response correlation using threading. This tests observability with blocking Kafka operations in an async web framework, to compare with java equivalent capabilities.

#### 3. Fire-and-Forget Kafka Pattern
```bash
curl http://localhost:9980/kafka-ff
```
**Behavior:** Asynchronous processing with no response waiting using synchronous Kafka producers - demonstrates event-driven architecture with mixed sync/async patterns.

#### 4. Database Operations Pattern
```bash
curl http://localhost:9980/db-ops
```
**Behavior:** Performs a database write followed by a read to the same key using synchronous database operations, demonstrating:
- SQLAlchemy ORM instrumentation (synchronous mode)
- Psycopg2 connection instrumentation (blocking operations)
- SQL query tracing
- Database connection pool monitoring
- Transaction management
- Data persistence operations
- **Blocking I/O in async endpoints** (intentional for testing observability)

**Response includes:**
- Timestamp of operation
- Database key used (constant: "test-key")
- Full record retrieved including value and update timestamp

#### 5. Elasticsearch Operations Pattern
```bash
curl http://localhost:9980/es-ops
```
**Behavior:** Performs a document index operation followed by a retrieval to the same document ID using synchronous Elasticsearch operations, demonstrating:
- Elasticsearch client instrumentation (blocking operations)
- Document indexing tracing
- Search and retrieval query tracing
- Index operations monitoring
- Document lifecycle operations
- **Blocking I/O in async endpoints** (intentional for testing observability)

**Response includes:**
- Timestamp of operation
- Document ID used (constant: "test-doc")
- Full document retrieved including content and timestamp

#### 6. gRPC Communication Pattern
```bash
curl http://localhost:9980/grpc
```
**Behavior:** Makes a synchronous gRPC call to processor service using Protocol Buffers binary protocol, demonstrating:
- gRPC client instrumentation (blocking operations)
- gRPC server instrumentation
- Binary protocol tracing with method names and status codes
- Trace context propagation via gRPC metadata
- High-performance RPC communication
- **Blocking gRPC calls in async endpoints** (intentional for testing observability)

**Response includes:**
- Timestamp of operation
- Protocol type (gRPC)
- Processor response with service name and status

## Load Testing

Generate high-volume requests for testing observability platforms:

```bash
# Example load testing with curl
for i in {1..1000}; do
  curl -s http://localhost:9980/rest-chain &
  curl -s http://localhost:9980/kafka-rr &
  curl -s http://localhost:9980/kafka-ff &
  curl -s http://localhost:9980/db-ops &
  curl -s http://localhost:9980/es-ops &
  curl -s http://localhost:9980/grpc &
done
wait
```

This script sends concurrent requests to test:
- Trace sampling and aggregation
- Metrics collection under load
- Error rate monitoring
- Service performance characteristics
- Database connection pool behavior under stress
- Elasticsearch index operations under load
- gRPC connection pooling and request throughput
- Kafka producer throughput with synchronous clients
- **Impact of blocking operations on async web server performance**

## Kafka Topics

The system uses the following Kafka topics:

| Topic | Purpose | Pattern |
|-------|---------|---------|
| `gateway-processor-request` | Gateway → Processor requests | Request-Reply & Fire-and-Forget |
| `gateway-processor-reply` | Processor → Gateway responses | Request-Reply only |

## Observability Features

### Distributed Tracing
- **Trace Propagation:** Automatic trace context propagation across REST, Kafka, and gRPC
- **Database Query Tracing:** SQL statements captured with execution times
- **Elasticsearch Query Tracing:** Index and search operations captured with execution times
- **gRPC Call Tracing:** RPC methods, status codes, and latencies captured
- **Span Correlation:** Parent-child relationships maintained across async boundaries
- **Error Tracking:** Failed operations captured as error spans

### Key Difference from Java Implementation

This Python implementation focuses on testing **synchronous (blocking) libraries** in an async web framework context:

- **Kafka:** Uses `confluent-kafka` (blocking) instead of `aiokafka` (async)
- **Database:** Uses `psycopg2` + `SQLAlchemy` sync mode instead of `asyncpg` + `SQLAlchemy` async mode
- **Elasticsearch:** Uses `elasticsearch-py` (blocking) instead of async Elasticsearch client
- **gRPC:** Uses `grpcio` (blocking) instead of `grpcio-async` or async gRPC alternatives
- **Testing Goals:**
  - How observability tools instrument blocking operations within async applications
  - Trace context propagation across sync/async and threading boundaries
  - Performance impact of blocking I/O on async event loops
  - Real-world scenarios where teams gradually migrate from sync to async libraries

**Note:** For production FastAPI applications, it's generally recommended to use async alternatives (aiokafka, asyncpg, async Elasticsearch, async gRPC, SQLAlchemy async mode) to avoid blocking the event loop. This project intentionally uses blocking libraries for observability testing purposes. TODO : add fully async equivalent implementations.
