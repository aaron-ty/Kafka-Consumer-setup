
import logging
from dotenv import load_dotenv
import os
from kafka_consumer.kafka_settings import KafkaEventConsumer
from kafka_consumer.consumer import process_auth_events,process_module_events
from kafka_consumer.monitor import start_observing
load_dotenv()

login_signup = os.getenv('LOGIN_SIGNUP_VALUE')
module_name = os.getenv('MODULE_NAME_VALUE')

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def main_kafka():
    consumer = KafkaEventConsumer()
    handlers = {
        os.getenv('LOGIN_SIGNUP_VALUE'): process_auth_events,
        os.getenv('MODULE_NAME_VALUE'): process_module_events,
    }
    # Start consuming from all topics in parallel
    futures = []
    for topic, handler in handlers.items():
        futures.append(
            consumer.executor.submit(consumer.process_topic, topic, handler)
        )
    # Wait for all consumers to complete
    for future in futures:
        try:
            future.result()
            
        except Exception as e:
            logger.error(f"Consumer thread failed: {e}")
if __name__ == "__main__":
    main_kafka()