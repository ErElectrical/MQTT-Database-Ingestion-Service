# print("Control Panel :" \
# "it stores all configuration information" \
# "like MQTT - broker IP" \
# "Host" \
# "Port No" \
# "Batch size etc.")

import os
import sys
from dotenv import load_dotenv

# Handle PyInstaller path
if getattr(sys, 'frozen', False):
    base_path = os.path.dirname(sys.executable)
else:
    base_path = os.path.dirname(os.path.abspath(__file__))

env_path = os.path.join(base_path, ".env")
load_dotenv(env_path)

print("ENV PATH:", env_path)


MQTT_BROKER = os.getenv("MQTT_BROKER", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", 1883))
# MQTT_TOPIC1 = os.getenv("MQTT_TOPIC1", "CX7000/Thickness Array")
MQTT_TOPIC2 = os.getenv("MQTT_TOPIC2", "CX7000/Status")
MQTT_COILINFO_SCHEMA = os.getenv("COILINFO_SCHEMA", "")
MQTT_COILDATA_SCHEMA = os.getenv("COILDATA_SCHEMA", "")
MQTT_Shifts = os.getenv("shifts", "A")
DB_DSN = os.getenv("DB_DSN")
print(f"✅ Configuration loaded: MQTT_BROKER = {MQTT_BROKER}, MQTT_PORT = {MQTT_PORT}, DB_DSN = {DB_DSN}")
table_coilinfo = os.getenv("table_coilinfo")
table_coildata = os.getenv("table_coildata")
DBStorage_Frequency_Seconds = float(os.getenv("DBStorage_Frequency_Seconds", 1))  
table_event_logs = os.getenv("table_event_logs","event_logs_MQTT")
table_event_logs_schema = os.getenv("event_logtable_schema", '{"events_json":"text","Logged_At":"DATETIME(3)"}')
BATCH_INSERT_ENABLED = os.getenv("BATCH_INSERT_ENABLED", "false").strip().lower()
BATCH_SIZE = int(os.getenv("BATCH_SIZE", 100))              # number of rows
BATCH_FLUSH_INTERVAL = int(os.getenv("BATCH_FLUSH_INTERVAL", 5))      # seconds

Db_retention_minutes = int(os.getenv("Dbretention_minutes", 60))
Min_Mqtt_Payload_Gap_Seconds = float(os.getenv("Min_Mqtt_Payload_Gap_Seconds", 0.5))

table_BatchCodeInfo = os.getenv("table_BatchCodeInfo")

SAVE_BATCH_CODE_INFO = os.getenv("SAVE_BATCH_CODE_INFO", "false").strip().lower()

print(f"✅ Configuration loaded: table_BatchCodeInfo = {table_BatchCodeInfo}, SAVE_BATCH_CODE_INFO = {SAVE_BATCH_CODE_INFO}")





