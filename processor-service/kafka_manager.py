import json
import logging
import threading
import time
from datetime import datetime
from typing import Dict, Tuple

from confluent_kafka import Consumer, KafkaError, Producer


class KafkaManager:
    """Manages Kafka producers and consumers for the processor service."""

    def __init__(self, bootstrap_servers: str = 'kafka:29092', client_id: str = 'processor-service-producer',
                 group_id: str = 'processor-service-group'):
        self.logger = logging.getLogger(__name__)
        self.bootstrap_servers = bootstrap_servers
        self.client_id = client_id
        self.group_id = group_id

        self.producer = Producer({
            'bootstrap.servers': self.bootstrap_servers,
            'client.id': self.client_id
        })

        self._start_kafka_consumers()

    def _start_kafka_consumers(self):
        """Start all Kafka consumers in background threads."""
        # Start gateway request consumer
        gateway_thread = threading.Thread(target=self._start_gateway_request_consumer, daemon=True)
        gateway_thread.start()

        self.logger.info("All Kafka consumers started successfully")

    def _start_gateway_request_consumer(self):
        """Kafka consumer for gateway-processor-request topic."""
        consumer = Consumer({
            'bootstrap.servers': self.bootstrap_servers,
            'group.id': self.group_id,
            'auto.offset.reset': 'earliest'
        })

        consumer.subscribe(['gateway-processor-request'])
        self.logger.info("Processor gateway request consumer started...")

        try:
            while True:
                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error() and msg.error().code() != KafkaError._PARTITION_EOF:
                    self.logger.error(f"Consumer error: {msg.error()}")
                    continue

                try:
                    message_key = msg.key().decode('utf-8') if msg.key() else None
                    message_body = msg.value().decode('utf-8') if msg.value() else None

                    self.logger.info(f"Received gateway request with key: {message_key}")
                    self._handle_gateway_request(message_key, message_body)

                except Exception as e:
                    self.logger.error(f"Error processing gateway request: {e}")
        finally:
            consumer.close()

    def _handle_gateway_request(self, message_key: str, message_body: str):
        """Router function that delegates to specific handlers based on message content."""
        # Determine if this is kafka-rr or kafka-ff based on message content
        is_fire_and_forget = "kafka-ff" in message_body

        if is_fire_and_forget:
            self._handle_gateway_kafka_ff_request(message_key, message_body)
        else:
            self._handle_gateway_kafka_rr_request(message_key, message_body)

    def _handle_gateway_kafka_rr_request(self, message_key: str, message_body: str):
        """Kafka consumer handler for kafka-rr (request-reply) pattern."""
        self.logger.info(f"Processor service received Kafka kafka-rr request from gateway with correlationId: "
                        f"{message_key} and message: {message_body}")
        time.sleep(0.02)
        self.logger.info("Processing request in processor service")

        # Simulate processing time
        time.sleep(0.05)

        # Create JSON string response directly
        processor_response = json.dumps({
            "service": "processor-service",
            "timestamp": datetime.now().isoformat(),
            "processedData": "Processed by Processor Service via Kafka",
            "data": "Data from Processor via Kafka!"
        })

        self.producer.produce(
            'gateway-processor-reply',
            key=message_key.encode('utf-8'),
            value=processor_response.encode('utf-8')
        )
        self.logger.info(f"Processor service sent Kafka reply to gateway with correlationId: {message_key}")
        self.producer.flush()

    def _handle_gateway_kafka_ff_request(self, message_key: str, message_body: str):
        """Kafka consumer handler for kafka-ff (fire-and-forget) pattern."""
        self.logger.info(f"Processor service received Kafka kafka-ff fire-and-forget request from gateway with "
                        f"correlationId: {message_key} and message: {message_body}")
        time.sleep(0.02)
        self.logger.info("Processing fire-and-forget request in processor service")

        # Simulate processing time
        time.sleep(0.05)

        self.logger.info("Processor service completed fire-and-forget processing, no response sent")
