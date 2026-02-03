# consumer.py
from concurrent.futures import ThreadPoolExecutor
import signal
import sys
from typing import Dict, Callable
from kafka import KafkaProducer, KafkaConsumer
#from confluent_kafka import Producer as KafkaProducer, Consumer as KafkaConsumer
import json
import logging
from typing import Any, Dict
from dotenv import load_dotenv
import os

load_dotenv()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

BROKER_URL = os.getenv('BROKER_URL')
MAX_RETRIES = int(os.getenv('MAX_RETRIES').split('#')[0].strip())
RETRY_DELAY = int(os.getenv('RETRY_DELAY').split('#')[0].strip()) # seconds
POLL_TIMEOUT = int(os.getenv('POLL_TIMEOUT').split('#')[0].strip()) # milliseconds
MAX_WORKS=int(os.getenv('MAX_WORKS').split('#')[0].strip())
class KafkaConnection:
    _producer = None
    _consumers = {}

    @classmethod
    def get_producer(cls):
        if cls._producer is None:
            cls._producer = KafkaProducer(
                bootstrap_servers=BROKER_URL,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                retries=MAX_RETRIES,
                acks='all'
            )
        return cls._producer

    @classmethod
    def get_consumer(cls, topic):
        if topic not in cls._consumers:
            cls._consumers[topic] = KafkaConsumer(
                topic,
                bootstrap_servers=BROKER_URL,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                group_id='my-group',
                value_deserializer=lambda v: json.loads(v.decode('utf-8')),
                session_timeout_ms=30000,
                heartbeat_interval_ms=10000
            )
        return cls._consumers[topic]

    @classmethod
    def close_all(cls):
        if cls._producer:
            cls._producer.close()
            cls._producer = None
        
        for consumer in cls._consumers.values():
            consumer.close()
        cls._consumers.clear()


class KafkaEventConsumer:
    def __init__(self):
        self.running = True
        self._setup_signal_handling()
        self.executor = ThreadPoolExecutor(max_workers=MAX_WORKS)  # Adjust based on your needs

    def _setup_signal_handling(self):
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)

    def _shutdown(self, signum, frame):
        logger.info("Shutting down consumers...")
        self.running = False
        self.executor.shutdown(wait=True)
        KafkaConnection.close_all()
        sys.exit(0)

    def process_topic(self, topic: str, handler: Callable[[Dict], None]):
        consumer = KafkaConnection.get_consumer(topic)
        logger.info(f"Started consuming from topic: {topic}")
        
        try:
            while self.running:
                messages = consumer.poll(timeout_ms=POLL_TIMEOUT)
                for topic_partition, msg_list in messages.items():
                    for message in msg_list:
                        try:
                            handler(message.value)
                        except Exception as e:
                            logger.error(f"Error processing message from {topic}: {e}")
        except Exception as e:
            logger.error(f"Error in consumer thread for {topic}: {e}")
        finally:
            consumer.close()