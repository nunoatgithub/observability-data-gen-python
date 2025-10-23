import asyncio
import os
from datetime import datetime

import httpx
from fastapi import FastAPI

from shared.logger_setup import LoggerSetup
from kafka_manager import KafkaManager
from database_manager import DatabaseManager
from elasticsearch_manager import ElasticsearchManager
from grpc_client import GrpcClient

logger = LoggerSetup.get_logger("gateway-service")
app = FastAPI(title="Gateway Service", version="1.0.0")

logger.info("FastAPI app created, initializing services...")

# Initialize services
kafka_manager = KafkaManager(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS"))
http_client = httpx.AsyncClient()
db_manager = DatabaseManager(database_url=os.getenv("DATABASE_URL"))
es_manager = ElasticsearchManager(elasticsearch_url=os.getenv("ELASTICSEARCH_URL"))
grpc_client = GrpcClient(host="processor-service", port=9090)

# Debug log after services initialized
logger.info("All services initialized successfully")

@app.get("/rest-chain")
async def rest_chain():
    logger.info("Gateway service received rest-chain request")
    await asyncio.sleep(0.02)

    logger.info("Calling processor service")

    try:
        response = await http_client.get("http://processor-service:9981/api/process")
        processor_data = response.json()
        response_data = {
            "message": "Hello World!",
            "service": "gateway-service",
            "timestamp": datetime.now().isoformat(),
            "processorResponse": processor_data
        }
        logger.info("Gateway service returning rest-chain response")
        return response_data
    except Exception as e:
        logger.error(f"Error calling processor service: {e}")
        return {
            "message": "Hello World - Error!",
            "service": "gateway-service",
            "timestamp": datetime.now().isoformat(),
            "error": "Failed to call processor service"
        }

@app.get("/kafka-rr")
async def kafka_rr():
    logger.info("Gateway service received kafka-rr request")
    await asyncio.sleep(0.02)
    logger.info("Sending Kafka request to processor service")

    try:
        processor_response = await kafka_manager.send_and_wait("gateway-processor-request", "kafka-rr-request")

        response_data = {
            "message": "Hello World via Kafka!",
            "service": "gateway-service",
            "timestamp": datetime.now().isoformat(),
            "processorResponse": processor_response
        }

        logger.info("Gateway service returning kafka-rr response")
        return response_data
    except Exception as e:
        logger.error(f"Error in kafka-rr Kafka request-reply: {e}")
        return {
            "message": "Hello World via Kafka - Error!",
            "service": "gateway-service",
            "timestamp": datetime.now().isoformat(),
            "error": f"Failed to get response from processor: {e}"
        }

@app.get("/kafka-ff")
async def kafka_ff():
    logger.info("Gateway service received kafka-ff request")
    await asyncio.sleep(0.02)
    logger.info("Sending fire-and-forget Kafka request to processor service")

    try:
        correlation_id = kafka_manager.send_fire_and_forget("gateway-processor-request", "kafka-ff-fire-forget-request")

        response_data = {
            "message": "Hello World Fire-and-Forget!",
            "service": "gateway-service",
            "timestamp": datetime.now().isoformat(),
            "correlationId": correlation_id,
            "status": "Request sent, no response expected"
        }

        logger.info("Gateway service returning kafka-ff response immediately")
        return response_data
    except Exception as e:
        logger.error(f"Error in kafka-ff endpoint: {e}")
        return {"error": "Failed to process kafka-ff request"}


@app.get("/db-ops")
async def db_ops():
    """
    Database operations endpoint - writes then reads from PostgreSQL.
    Tests database instrumentation and query tracing.

    NOTE: This endpoint uses SYNCHRONOUS database operations (psycopg2 + SQLAlchemy)
    in an async endpoint. This is intentional to test:
    - Observability instrumentation with blocking I/O in async contexts
    - Trace context propagation across sync/async boundaries
    - Performance impact of blocking database calls in async web frameworks

    For production FastAPI apps, consider using asyncpg + SQLAlchemy async mode instead.
    """
    logger.info("Gateway service received db-ops request")
    await asyncio.sleep(0.02)

    try:
        # Write to database (BLOCKING OPERATION - not using await)
        logger.info("Writing to database")
        test_key = "test-key"
        test_value = f"test-value-{datetime.now().isoformat()}"

        # This blocks the event loop - intentional for testing observability
        db_manager.write_key_value(test_key, test_value)
        logger.info(f"Successfully wrote to database: key={test_key}")

        # Read from database (BLOCKING OPERATION - not using await)
        logger.info("Reading from database")
        # This blocks the event loop - intentional for testing observability
        record = db_manager.read_key_value(test_key)

        if record:
            response_data = {
                "message": "Hello World from Database!",
                "service": "gateway-service",
                "timestamp": datetime.now().isoformat(),
                "database": {
                    "key": record.key,
                    "value": record.value,
                    "updatedAt": record.updated_at.isoformat()
                }
            }
            logger.info("Gateway service returning db-ops response with database data")
            return response_data
        else:
            logger.error("Failed to retrieve data from database")
            return {
                "message": "Hello World from Database - Error!",
                "service": "gateway-service",
                "timestamp": datetime.now().isoformat(),
                "error": "Failed to retrieve data from database"
            }
    except Exception as e:
        logger.error(f"Error in db-ops database operations: {e}")
        return {
            "message": "Hello World from Database - Error!",
            "service": "gateway-service",
            "timestamp": datetime.now().isoformat(),
            "error": f"Database operation failed: {e}"
        }


@app.get("/es-ops")
async def es_ops():
    """
    Elasticsearch operations endpoint - indexes then retrieves a document from Elasticsearch.
    Tests Elasticsearch instrumentation and query tracing.

    NOTE: This endpoint uses SYNCHRONOUS Elasticsearch operations in an async endpoint.
    This is intentional to test:
    - Observability instrumentation with blocking I/O in async contexts
    - Trace context propagation across sync/async boundaries
    - Performance impact of blocking Elasticsearch calls in async web frameworks

    For production FastAPI apps, consider using async Elasticsearch client instead.
    """
    logger.info("Gateway service received es-ops request - testing Elasticsearch operations")
    await asyncio.sleep(0.01)

    try:
        # Write to Elasticsearch (BLOCKING OPERATION - not using await)
        logger.info("Writing to Elasticsearch")
        test_doc_id = "test-doc"
        now = datetime.now()
        test_content = f"Indexed at {now.isoformat()}"

        # This blocks the event loop - intentional for testing observability
        es_manager.index_document(test_doc_id, test_content, now)
        logger.info(f"Successfully wrote to Elasticsearch: id={test_doc_id}")

        # Read from Elasticsearch (BLOCKING OPERATION - not using await)
        logger.info("Reading from Elasticsearch")
        # This blocks the event loop - intentional for testing observability
        document = es_manager.get_document(test_doc_id)

        if document:
            response_data = {
                "message": "Hello World with Elasticsearch!",
                "service": "gateway-service",
                "timestamp": now.isoformat(),
                "elasticsearchOperation": "write and read",
                "documentId": test_doc_id,
                "elasticsearchDocument": {
                    "id": test_doc_id,
                    "content": document.get("content"),
                    "timestamp": document.get("timestamp")
                }
            }
            logger.info("Gateway service returning es-ops response with Elasticsearch data")
            return response_data
        else:
            logger.error("Failed to retrieve document from Elasticsearch")
            return {
                "message": "Hello World with Elasticsearch - Error!",
                "service": "gateway-service",
                "timestamp": now.isoformat(),
                "error": "Failed to retrieve document from Elasticsearch"
            }
    except Exception as e:
        logger.error(f"Error in es-ops Elasticsearch operations: {e}")
        return {
            "message": "Hello World with Elasticsearch - Error!",
            "service": "gateway-service",
            "timestamp": datetime.now().isoformat(),
            "error": f"Elasticsearch operation failed: {e}"
        }


@app.get("/grpc")
async def grpc():
    """
    gRPC communication endpoint - makes a synchronous gRPC call to processor service.
    Tests gRPC instrumentation and binary protocol tracing.

    NOTE: This endpoint uses SYNCHRONOUS gRPC calls in an async endpoint.
    This is intentional to test:
    - Observability instrumentation with blocking gRPC calls in async contexts
    - Trace context propagation across gRPC metadata
    - Performance impact of blocking RPC calls in async web frameworks
    - High-performance binary protocol communication

    For production FastAPI apps, consider using async gRPC (grpcio-async) instead.
    """
    logger.info("Gateway service received grpc request - testing gRPC communication")
    await asyncio.sleep(0.01)

    try:
        # Make gRPC call (BLOCKING OPERATION - not using await)
        logger.info("Calling processor service via gRPC")
        # This blocks the event loop - intentional for testing observability
        grpc_response = grpc_client.process("grpc-request")
        logger.info(f"Successfully received gRPC response")

        response_data = {
            "message": "Hello World via gRPC!",
            "service": "gateway-service",
            "timestamp": datetime.now().isoformat(),
            "protocol": "gRPC",
            "processorResponse": grpc_response
        }

        logger.info("Gateway service returning grpc response with gRPC data")
        return response_data

    except Exception as e:
        logger.error(f"Error in grpc gRPC communication: {e}")
        return {
            "message": "Hello World via gRPC - Error!",
            "service": "gateway-service",
            "timestamp": datetime.now().isoformat(),
            "error": f"gRPC call failed: {e}"
        }
