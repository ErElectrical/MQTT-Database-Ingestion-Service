
# print("MQTT DataBase Ingestion Service")
# print("Power Button of the DB Ingestion Serive" \
# "Starts MQTT Client" \
# "Start Worker Thread" \
# "Initialize everything")

# print("MQTT DataBase Ingestion Service")

import threading
from venv import logger
from logger_config import setup_logger
from mqtt_client import start_mock_data, start_mqtt
from random import random
import os

# 👇 import from your new single-file pipeline
from worker import (
    
    batch_timer_flush,
    event_db_worker,
    ingestion_worker,
    parser_worker,
    processing_worker,
    db_worker,
    data_queue,
    batch_timer_flush)

from config import (
    MQTT_BROKER,
    table_coildata,
    table_coilinfo,
    BATCH_INSERT_ENABLED)

from db import get_connection, setup_retention


import logging
from logging.handlers import TimedRotatingFileHandler
log_file = "server.log"
LOG_DIR = "logs"  

print(" ✅ Initializing system...")
#ogger = setup_logger()

os.makedirs(LOG_DIR, exist_ok=True)

log_file = os.path.join(LOG_DIR, "server.log")

log_handler = TimedRotatingFileHandler(
    log_file,
    when='midnight',
    interval=1,
    backupCount=15,
    encoding='utf-8'
)

log_handler.setFormatter(
    logging.Formatter('[%(asctime)s] %(levelname)s: %(message)s')
)

logging.basicConfig(
    level=logging.DEBUG,
    handlers=[log_handler, logging.StreamHandler()]
)

def logger_obj():
    logger =  logging.getLogger("MQTT_Ingestion_Service")
    return logger

    
def start_pipeline():

  
    # 🔹 Processing threads
    
    for _ in range(1):
        threading.Thread(target=processing_worker, daemon=True).start()
        print("✅ Processing worker started")

    # 🔹 DB workers (MOST IMPORTANT)
    for _ in range(1):
        threading.Thread(target=db_worker, daemon=True).start()


     # 🔥 NEW: Event DB worker
    for _ in range(1):   # start with 1 or 2
        threading.Thread(target=event_db_worker, daemon=True).start()

    if BATCH_INSERT_ENABLED.lower() == "true":
        threading.Thread(target=batch_timer_flush, daemon=True).start()

    

    print("✅ Multi-threaded pipeline started")
    logging.info("✅ Multi-threaded pipeline started")



def main():
    # Start pipeline
    logging.info("🚀 MQTT DataBase Ingestion Service Started")
    conn = get_connection()

    if conn:
        setup_retention(
            conn,
            table_main= table_coilinfo,
            table_secondary=table_coildata,
            retention_minutes=60
        )

    

    # 🚀 Start MQTT (blocking)
    # MQTT should PUSH data into data_queue
    start_pipeline()
    #start_mqtt()
    
    #this below line starts dummy feeding to the pipeline. You can comment it out when you have real MQTT data coming in.


    start_mock_data(0.002)
    #start_pipeline()
    


if __name__ == "__main__":
    print(" ✅ MQTT DataBase Ingestion Service Started")
    main()