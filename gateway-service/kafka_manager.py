import asyncio
import json
import logging
import threading
import uuid
from typing import Dict, Tuple

from confluent_kafka import Producer, Consumer, KafkaError


class KafkaManager:
    """Simple wrapper for Kafka operations"""

    def __init__(self, bootstrap_servers: str = 'kafka:29092', client_id: str = 'gateway-service-producer',
                 group_id: str = 'gateway-service-group'):
        self.logger = logging.getLogger(__name__)
        self.bootstrap_servers = bootstrap_servers
        self.client_id = client_id
        self.group_id = group_id

        self.producer = Producer({
            'bootstrap.servers': self.bootstrap_servers,
            'client.id': self.client_id
        })
        self.pending_requests: Dict[str, Tuple[asyncio.Future, asyncio.AbstractEventLoop]] = {}
        self._start_consumer()

    def _start_consumer(self):
        """Start Kafka consumer in background thread"""
        consumer_thread = threading.Thread(target=self._run_consumer, daemon=True)
        consumer_thread.start()
        self.logger.info("Kafka consumer started")

    def _run_consumer(self):
        """Consumer loop"""
        consumer = Consumer({
            'bootstrap.servers': self.bootstrap_servers,
            'group.id': self.group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True
        })

        consumer.subscribe(['gateway-processor-reply'])

        try:
            while True:
                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error() and msg.error().code() != KafkaError._PARTITION_EOF:
                    self.logger.error(f"Consumer error: {msg.error()}")
                    continue

                if not msg.error():
                    self._handle_reply(msg)
        finally:
            consumer.close()

    def _handle_reply(self, msg):
        """Handle Kafka reply messages"""
        try:
            message_key = msg.key().decode('utf-8') if msg.key() else None
            message_body = msg.value().decode('utf-8') if msg.value() else None

            if message_key in self.pending_requests:
                future, loop = self.pending_requests[message_key]
                loop.call_soon_threadsafe(future.set_result, message_body)
            else:
                self.logger.warning(f"Unexpected reply for key: {message_key}")
        except Exception as e:
            self.logger.error(f"Error processing reply: {e}")

    async def send_and_wait(self, topic: str, message: str, timeout: float = 10.0):
        """Send Kafka message and wait for reply"""
        self.logger.info(f"Starting send_and_wait to topic: {topic}")
        message_key = str(uuid.uuid4())
        response_future = asyncio.Future()
        # Store both the future and current event loop for cross-thread communication
        current_loop = asyncio.get_running_loop()
        self.pending_requests[message_key] = (response_future, current_loop)

        try:
            self.logger.info(f"Producing message to {topic} with key {message_key}")
            self.producer.produce(
                topic,
                key=message_key.encode('utf-8'),
                value=message.encode('utf-8')
            )
            self.logger.info("Message produced, calling flush()")
            self.producer.flush()
            self.logger.info("Producer flush completed, waiting for response")

            response = await asyncio.wait_for(response_future, timeout=timeout)
            self.logger.info(f"Received response: {response}")

            # Parse JSON if possible
            try:
                return json.loads(response) if isinstance(response, str) else response
            except:
                return response
        finally:
            if message_key in self.pending_requests:
                del self.pending_requests[message_key]

    def send_fire_and_forget(self, topic: str, message: str):
        """Send fire-and-forget message"""
        message_key = str(uuid.uuid4())
        self.producer.produce(
            topic,
            key=message_key.encode('utf-8'),
            value=message.encode('utf-8')
        )
        return message_key
