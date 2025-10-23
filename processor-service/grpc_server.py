import asyncio
import logging
import time
from concurrent import futures

import grpc
from opentelemetry.instrumentation.grpc import GrpcInstrumentorServer

from shared import processor_pb2, processor_pb2_grpc

logger = logging.getLogger(__name__)


class ProcessorServiceServicer(processor_pb2_grpc.ProcessorServiceServicer):
    """
    gRPC service implementation for the Processor service.
    Automatically instrumented by OpenTelemetry for gRPC tracing.
    """

    def Process(self, request, context):
        """
        Process a gRPC request and return a response.

        Args:
            request: ProcessRequest message
            context: gRPC context

        Returns:
            ProcessResponse message
        """
        logger.info(f"Processor gRPC service received request: {request.message}")

        # Simulate some processing time
        time.sleep(0.015)

        response = processor_pb2.ProcessResponse(
            message=f"Processed via gRPC: {request.message}",
            service="processor-service",
            timestamp=int(time.time() * 1000),
            status="success"
        )

        logger.info(f"Processor gRPC service returning response")
        return response


class GrpcServer:
    """
    Manages the gRPC server lifecycle.
    """

    def __init__(self, port: int = 9090):
        """
        Initialize gRPC server.

        Args:
            port: Port to listen on (default: 9090)
        """
        self.port = port
        self.server = None

    def start(self):
        """
        Start the gRPC server.
        """
        # Instrument gRPC server with OpenTelemetry
        grpc_server_instrumentor = GrpcInstrumentorServer()
        grpc_server_instrumentor.instrument()

        # Create gRPC server with thread pool
        self.server = grpc.server(
            futures.ThreadPoolExecutor(max_workers=10),
            options=[
                ('grpc.max_send_message_length', 50 * 1024 * 1024),
                ('grpc.max_receive_message_length', 50 * 1024 * 1024),
            ]
        )

        # Add the service to the server
        processor_pb2_grpc.add_ProcessorServiceServicer_to_server(
            ProcessorServiceServicer(), self.server
        )

        # Bind to port
        self.server.add_insecure_port(f'[::]:{self.port}')

        # Start the server
        self.server.start()
        logger.info(f"gRPC server started on port {self.port}")

    def stop(self, grace_period: int = 5):
        """
        Stop the gRPC server.

        Args:
            grace_period: Time to wait for active RPCs to complete (seconds)
        """
        if self.server:
            logger.info("Stopping gRPC server...")
            self.server.stop(grace_period)
            logger.info("gRPC server stopped")

    async def serve_forever(self):
        """
        Keep the gRPC server running.
        """
        if self.server:
            try:
                # Keep the server running
                while True:
                    await asyncio.sleep(1)
            except KeyboardInterrupt:
                self.stop()
