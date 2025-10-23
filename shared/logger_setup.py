"""
OpenTelemetry Logger Setup for distributed tracing and log correlation.

This module provides a centralized logger configuration class that:
- Configures basic Python logging
- Sets up OpenTelemetry logging with OTLP exporter
- Prevents duplicate handler registration
- Correlates logs with distributed traces
"""

import logging

from opentelemetry._logs import set_logger_provider, get_logger_provider
from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor


class LoggerSetup:
    """
    Centralized logger setup class for OpenTelemetry integration.

    This class manages the initialization of OpenTelemetry logging infrastructure
    and provides logger instances for each service.
    """

    _initialized = False

    @classmethod
    def _initialize_otel_logging(cls) -> None:
        """
        Initialize OpenTelemetry logging infrastructure.

        This is called once to set up the global OpenTelemetry logging provider
        and handlers. Uses defensive checks to prevent duplicate initialization.
        """
        if cls._initialized:
            return

        # Configure basic logging FIRST
        logging.basicConfig(level=logging.INFO)

        # Configure OpenTelemetry logging - defensive approach to prevent duplicates
        if not isinstance(get_logger_provider(), LoggerProvider):
            logger_provider = LoggerProvider()
            set_logger_provider(logger_provider)

            otlp_exporter = OTLPLogExporter()
            logger_provider.add_log_record_processor(BatchLogRecordProcessor(otlp_exporter))

            # Check if OTLP handler already exists
            root_logger = logging.getLogger()
            otlp_handler_exists = any(isinstance(h, LoggingHandler) for h in root_logger.handlers)

            if not otlp_handler_exists:
                handler = LoggingHandler(level=logging.NOTSET, logger_provider=logger_provider)
                root_logger.addHandler(handler)
                root_logger.setLevel(logging.INFO)

        cls._initialized = True

    @classmethod
    def get_logger(cls, service_name: str) -> logging.Logger:
        """
        Get a configured logger instance for the specified service.

        This method ensures OpenTelemetry logging is initialized and returns
        a logger instance that will automatically correlate logs with traces.

        Args:
            service_name: Name of the service for logger identification

        Returns:
            Configured logger instance for the service

        Example:
            >>> logger = LoggerSetup.get_logger("gateway-service")
            >>> logger.info("Service started")
        """
        # Ensure OpenTelemetry logging is initialized
        cls._initialize_otel_logging()

        # Create and return logger for this service
        logger = logging.getLogger(service_name)
        logger.info(f"Logger initialized for {service_name}")

        return logger

