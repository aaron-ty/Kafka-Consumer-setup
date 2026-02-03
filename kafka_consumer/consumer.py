
import logging
from typing import Any, Dict
from kafka_consumer.dataprocess import update_json_entry_

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def process_auth_events(event: Dict):
    unique_code = event.get("unique_code")
    if not unique_code:
        logger.error("Error: 'unique_code' is required in the event data.")
        return
    
    data_json = {
        "unique_code": unique_code,
        "JWT": event.get("JWT"),
    }
    try:
        updated_data = update_json_entry_(data_json)
        logger.info(f"Updated auth data: {updated_data}")
    except Exception as e:
        logger.error(f"Error updating auth data: {e}")

def process_module_events(event: Dict):
    unique_code = event.get("unique_code")
    if not unique_code:
        logger.error("Error: 'unique_code' is required in the event data.")
        return
    
    module = event.get("module")
    data_json = {
        "unique_code": unique_code,
        "module": module
    }
    try:
        updated_data = update_json_entry_(data_json)
        logger.info(f"Updated module data: {updated_data}")
    except Exception as e:
        logger.error(f"Error updating module data: {e}")
  
  