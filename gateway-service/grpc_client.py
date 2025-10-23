import logging
import time

import grpc
from opentelemetry.instrumentation.grpc import GrpcInstrumentorClient

from shared import processor_pb2, processor_pb2_grpc

logger = logging.getLogger(__name__)


class GrpcClient:
    """
    gRPC client for communicating with the Processor service.
    Automatically instrumented by OpenTelemetry for gRPC tracing.
    """

    def __init__(self, host: str = "processor-service", port: int = 9090):
        """
        Initialize gRPC client.

        Args:
            host: Processor service hostname
            port: Processor service gRPC port
        """
        self.address = f"{host}:{port}"
        self.channel = None
        self.stub = None

        # Instrument gRPC client with OpenTelemetry
        grpc_client_instrumentor = GrpcInstrumentorClient()
        grpc_client_instrumentor.instrument()

        self._connect()

    def _connect(self):
        """
        Establish connection to the gRPC server.
        """
        logger.info(f"Connecting to gRPC server at {self.address}")

        # Create insecure channel
        self.channel = grpc.insecure_channel(
            self.address,
            options=[
                ('grpc.max_send_message_length', 50 * 1024 * 1024),
                ('grpc.max_receive_message_length', 50 * 1024 * 1024),
                ('grpc.keepalive_time_ms', 10000),
                ('grpc.keepalive_timeout_ms', 5000),
            ]
        )

        # Create stub
        self.stub = processor_pb2_grpc.ProcessorServiceStub(self.channel)
        logger.info("gRPC client connected successfully")

    def process(self, message: str) -> dict:
        """
        Send a process request via gRPC.

        Args:
            message: Message to process

        Returns:
            Dictionary with response data
        """
        logger.info(f"Sending gRPC request: {message}")

        try:
            # Create request
            request = processor_pb2.ProcessRequest(
                message=message,
                timestamp=int(time.time() * 1000)
            )

            # Make the gRPC call (blocking operation - intentional for observability testing)
            response = self.stub.Process(request, timeout=10.0)

            # Convert response to dict
            result = {
                "message": response.message,
                "service": response.service,
                "timestamp": response.timestamp,
                "status": response.status
            }

            logger.info(f"Received gRPC response: {result}")
            return result

        except grpc.RpcError as e:
            logger.error(f"gRPC call failed: {e.code()} - {e.details()}")
            raise

    def close(self):
        """
        Close the gRPC channel.
        """
        if self.channel:
            logger.info("Closing gRPC channel")
            self.channel.close()
