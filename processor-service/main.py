import asyncio
import os
from datetime import datetime

from fastapi import FastAPI

from shared.logger_setup import LoggerSetup
from kafka_manager import KafkaManager
from grpc_server import GrpcServer


logger = LoggerSetup.get_logger("processor-service")
app = FastAPI(title="Processor Service", version="1.0.0")

# initialize services
kafka_manager = KafkaManager(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS"))
grpc_server = GrpcServer(port=9090)

# Start gRPC server on application startup
@app.on_event("startup")
async def startup_event():
    logger.info("Starting gRPC server...")
    grpc_server.start()
    logger.info("All services started successfully")

# Stop gRPC server on application shutdown
@app.on_event("shutdown")
async def shutdown_event():
    logger.info("Shutting down gRPC server...")
    grpc_server.stop()

@app.get("/api/process")
async def process_request():
    logger.info("Processor service received request")
    await asyncio.sleep(0.03)
    logger.info("Processing request in processor service")

    await asyncio.sleep(0.05)  # Simulate processing time

    response_data = {
        "service": "processor-service",
        "timestamp": datetime.now().isoformat(),
        "processedData": "Processed by Processor Service",
        "data": "Data from Processor!"
    }

    logger.info("Processor service returning processed data")
    return response_data
