# print("what it does" \
#  "Reads data from queue" \
#  "Parses JSON"\
#  "Sends to database")
# print("Multi-threaded ingestion system started...")

import threading
from queue import Queue
import json
from datetime import datetime
import pyodbc
import time
from datetime import datetime, timedelta
from collections import defaultdict
import re
#from  main import logger_obj
import logging

#logger = logging.getLogger(__name__)from  main import logger_obj

logger = logging.getLogger(__name__)

# ================= CONFIG =================
from config import (
    MQTT_COILDATA_SCHEMA,
    MQTT_COILINFO_SCHEMA,
    MQTT_Shifts,
    table_coildata,
    table_coilinfo,
    DBStorage_Frequency_Seconds,
    table_event_logs,
    table_event_logs_schema,
    BATCH_FLUSH_INTERVAL,
    BATCH_INSERT_ENABLED,
    BATCH_SIZE,
    table_BatchCodeInfo,
    SAVE_BATCH_CODE_INFO
)

from db import get_connection

# ================= QUEUES =================
raw_queue = Queue(maxsize=10000)
process_queue = Queue(maxsize=10000)
db_queue = Queue(maxsize=10000)
event_queue = Queue(maxsize=10000)

# External input queue (your existing one)
data_queue = Queue()

coil_state = {
    "last_coil_plc": None,
    "current_coil_id": None,
    "current_batch_code_id": None
}

coil_lock = threading.Lock()

bucket_store = defaultdict(list)
bucket_lock = threading.Lock()

batch_buffer = []
last_flush_time = time.time()
batch_lock = threading.Lock()

current_Topic = ''

current_Topiclock = threading.Lock()

AVERAGE_KEYS = {"Thickness_Averages"}

C_frame_EventLogs = None

last_event_list = []
event_lock = threading.Lock()

plctm_offset = 3860147684520



# ================= UTIL FUNCTIONS =================

def safe_json_load(payload):
    try:
        decoder = json.JSONDecoder()
        obj, index = decoder.raw_decode(payload)
        return obj
    except json.JSONDecodeError as e:
        print("Invalid JSON:", e)
        logging.error(f"Invalid JSON: {e} - Payload: {payload}")
        return None


def get_shift_no(shifts, current_time=None):
    if current_time is None:
        current_time = datetime.now().time()

    for shift_name, (start_str, end_str) in shifts.items():
        start = datetime.strptime(start_str, "%H:%M").time()
        end = datetime.strptime(end_str, "%H:%M").time()

        if start < end:
            if start <= current_time < end:
                return shift_name
        else:
            if current_time >= start or current_time < end:
                return shift_name

    return None


def average_data(buffer):
    if not buffer:
        return None

    avg_result = {}
    last_row = buffer[-1]

    try :


        for key in buffer[0].keys():

            # 🔥 Keys to be averaged
            if key in AVERAGE_KEYS:
                values = [
                    row.get(key) for row in buffer
                    if isinstance(row.get(key), (int, float))
                ]

                if values:
                    avg_result[key] = sum(values) / len(values)
                else:
                    avg_result[key] = buffer[-1].get(key)


            else:
                # ✅ All other keys → last value
                avg_result[key] = buffer[-1].get(key)

        return avg_result
    except Exception as e:
        print(f"Error in average_data: {e}")
        logging.error(f"Error in average_data: {e} - Buffer: {buffer}")



def ensure_batch_code_table(cursor):
    query = f"""
        CREATE TABLE IF NOT EXISTS `{table_BatchCodeInfo}` (
            `id` INT AUTO_INCREMENT PRIMARY KEY,
            `BatchCode` VARCHAR(100) NOT NULL UNIQUE,
            `CreatedAt` DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3)
        )
    """
    cursor.execute(query)
    print(f"Ensured BatchCode table exists: {table_BatchCodeInfo}")
    logging.info(f"Ensured BatchCode table exists: {table_BatchCodeInfo}")


def get_or_create_batch_code_id(cursor, batch_code):
    batch_code = str(batch_code).strip()

    if not batch_code:
        raise ValueError("BatchCode cannot be empty")

    query = f"""
        INSERT INTO `{table_BatchCodeInfo}` (`BatchCode`)
        VALUES (?)
        ON DUPLICATE KEY UPDATE `id` = LAST_INSERT_ID(`id`)
    """

    cursor.execute(query, batch_code)
    cursor.execute("SELECT LAST_INSERT_ID()")

    result = cursor.fetchone()

    return int(result[0])


        


# ================= DB HELPERS =================

def create_table_if_not_exists(cursor, table_name, schema, primary_key):

    try :
        columns = [f"`{primary_key}` BIGINT AUTO_INCREMENT PRIMARY KEY"]

        for col, dtype in schema.items():
            if "datetime" in dtype.lower():
                columns.append(f"`{col}` {dtype} DEFAULT CURRENT_TIMESTAMP")
            else:
                columns.append(f"`{col}` {dtype}")

        query = f"CREATE TABLE IF NOT EXISTS `{table_name}` ({', '.join(columns)})"
        cursor.execute(query)
        logging.info(f"Ensured table exists: {table_name}")
    except Exception as e:
        print(f"Error creating table {table_name}: {e}")
        logging.error(f"Error creating table {table_name}: {e} - Schema: {schema}")


def get_existing_columns(cursor, table_name):
    cursor.execute(f"SHOW COLUMNS FROM `{table_name}`")
    return [row[0] for row in cursor.fetchall()]


def add_missing_columns(cursor, table_name, schema):
    existing_columns = get_existing_columns(cursor, table_name)

    for col, dtype in schema.items():
        if col not in existing_columns:
            if "datetime" in dtype.lower():
                cursor.execute(
                    f"ALTER TABLE `{table_name}` "
                    f"ADD COLUMN `{col}` {dtype} DEFAULT CURRENT_TIMESTAMP"
                )
            else:
                cursor.execute(
                    f"ALTER TABLE `{table_name}` ADD COLUMN `{col}` {dtype}"
                )


def ensure_table_schema(cursor, table_name, schema, primary_key):
    create_table_if_not_exists(cursor, table_name, schema, primary_key)
    add_missing_columns(cursor, table_name, schema)


def insert_coilinfo(cursor, table_name, data, schema):
    columns, values, placeholders = [], [], []

    try :
        for col, dtype in schema.items():
            columns.append(f"`{col}`")
            placeholders.append("?")

            if col in data and data[col] is not None:
                values.append(data[col])
            else:
                if col.lower() == "coil_produced_date":
                    values.append(datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
                elif col.lower() == "shift_no":
                    values.append(get_shift_no(json.loads(MQTT_Shifts)))
                elif "INT" in dtype.upper() or "DOUBLE" in dtype.upper():
                    values.append(0)
                else:
                    values.append("")

        query = f"INSERT INTO `{table_name}` ({', '.join(columns)}) VALUES ({', '.join(placeholders)})"
        cursor.execute(query, values)

        cursor.execute("SELECT LAST_INSERT_ID()")

        #logging.info(f"Inserted new coil info, ID: ")        
        return int(cursor.fetchone()[0])
    except Exception as e:
        print(f"Error inserting coil info: {e}")
        logging.error(f"Error inserting coil info: {e} - Data: {data} - Schema: {schema}")
        



def insert_dynamic(cursor, table_name, data, schema):
    columns, values, placeholders = [], [], []
    #print(f"Inserting into {table_name}: {data}")
    print(f"data for insertion comes at {datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}")
    data["Created_At"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    DIVIDE_BY_10_TAGS = {
        "Line_Speed_PLC",
        "Length_PLC"
    }

    try :
        for col, dtype in schema.items():
            columns.append(f"`{col}`")
            placeholders.append("?")

            if col in data and data[col] is not None:

                value = data[col]

                if col in DIVIDE_BY_10_TAGS:
                    try:
                        value = float(value) / 10
                    except (ValueError, TypeError):
                        pass

                values.append(value)

            elif col.lower() == "recipe":
                recipe_list = data.get("RECIPE_LIST",['default_recipe'])
                recipe_indx = int(data.get("set_recipe_item", 0)) - 1
                if isinstance(recipe_list, list) and 0 <= recipe_indx < len(recipe_list):
                    values.append(recipe_list[recipe_indx])
                else:
                    values.append("")
            else:
                if "INT" in dtype.upper() or "DOUBLE" in dtype.upper():
                    values.append(0)
                elif "DATETIME" in dtype.upper():
                    values.append(datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3])
                else:
                    values.append("")

        query = f"INSERT INTO `{table_name}` ({', '.join(columns)}) VALUES ({', '.join(placeholders)})"
        cursor.execute(query, values)

    except Exception as e:
        print(f"Error inserting dynamic data: {e}")
        logging.error(f"Error inserting dynamic data: {e} - Data: {data} - Schema: {schema} and query: {query} and values: {values}")



def plc_to_timestamp(plc_time, offset, to_ist=True):
    # Step 1: Add offset
    total_ms = plc_time + offset

    # Step 2: Convert ms → seconds
    seconds = total_ms / 1000.0

    # Step 3: LabVIEW epoch (1904)
    labview_epoch = datetime(1904, 1, 1)

    # Step 4: Get datetime
    result_time = labview_epoch + timedelta(seconds=seconds)

    # Step 5: Convert to IST if needed
    if to_ist:
        result_time += timedelta(hours=5, minutes=30)

    return result_time


def get_plc_second(plc_time_ms):
    """
    Convert PLC time (ms) → second bucket
    """
    return plc_time_ms // 1000


def bulk_insert(cursor, table_name, data_list, schema):
    if not data_list:
        return

    columns = list(schema.keys())
    col_string = ", ".join(f"`{col}`" for col in columns)
    placeholders = ", ".join(["?"] * len(columns))

    query = f"INSERT INTO `{table_name}` ({col_string}) VALUES ({placeholders})"

    values_list = []
    DIVIDE_BY_10_TAGS = {
    "Line_Speed_PLC",
    "Length_PLC"
    }

    try :

        for data in data_list:
            row = []

            for col, dtype in schema.items():
                if col in data and data[col] is not None:

                    value = data[col]

                    if col in DIVIDE_BY_10_TAGS:
                        try:
                            value = float(value) / 10
                        except (ValueError, TypeError):
                            pass

                    row.append(value)

                elif col.lower() == "recipe":
                    recipe_list = data.get("RECIPE_LIST",['default_recipe'])
                    recipe_indx = data.get("set_recipe_item", 0)
                    if isinstance(recipe_list, list) and 0 <= recipe_indx < len(recipe_list):
                        row.append(recipe_list[recipe_indx])
                    else:
                        row.append("")

                else :
                    if "INT" in dtype.upper() or "DOUBLE" in dtype.upper():
                        row.append(0)
                    elif "DATETIME" in dtype.upper():
                        row.append(datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3])
                    else:
                        row.append("")

            values_list.append(tuple(row))

        

        cursor.fast_executemany = True  # 🔥 IMPORTANT for pyodbc performance
        #cursor.executemany(query, values_list)

        try:
            cursor.executemany(query, values_list)

        except Exception as e:
            print("EXECUTEMANY FAILED:", e)

            for i, row in enumerate(values_list):
                try:
                    cursor.execute(query, row)
                except Exception as er:
                    print(f"BAD ROW {i}:", er)
                    print(row)
                    break

    except Exception as e:  
        print(f"Error in bulk insert: {e}")
        logging.error(f"Error in bulk insert: {e} - Data List: {data_list} - Schema: {schema}")



# ================= Event Handlers =================

def parse_event(event):
    match = re.match(r"(-?\d+)[- ]+(.*)", event)
    if match:
        return int(match.group(1)), match.group(2).strip()
    return None, None




def get_new_events(current_list):
    global last_event_list

    current_clean = [e for e in current_list if e and e.strip() != ""]
    new_events = []

    for i, val in enumerate(current_clean):
        if i >= len(last_event_list) or val != last_event_list[i]:
            new_events.append(val)

    last_event_list = current_clean.copy()
    return new_events


def build_events_list(events, plc_to_timestamp, offset):
    events_list = []

    with event_lock:
        new_events = get_new_events(events)

    for event in new_events:
        plc_time_event, message = parse_event(event)
        if plc_time_event is None:
            continue

        ts = plc_to_timestamp(plc_time_event, offset, True)

        events_list.append({
            "event_type": message,
            "event_time": ts.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        })

    return events_list



# ================= WORKERS =================

def ingestion_worker():
    pass
    # #monitor()
    # while True:
    #     topic, payload = data_queue.get()
    #     if not payload:
    #         continue
    #     raw_queue.put((topic, payload))


def monitor():
    while True:
        print(f"""
        RAW: {raw_queue.qsize()}
        PROCESS: {process_queue.qsize()}
        DB: {db_queue.qsize()}
        """)
        time.sleep(5)


def parser_worker():
    pass
    # while True:
    #     topic, payload = raw_queue.get()

    #     data = safe_json_load(payload)
    #     if not data:
    #         continue

    #     # C_frame_EventLogs = data.get("Cframe_Event_Logs", None)
    #     # print(f"Event log found : {C_frame_EventLogs}")

    #     #data["Created_At"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    #     process_queue.put(data)
    #     #print(data)

def flush_ready_buckets():
    """
    Flush only COMPLETED PLC seconds
    """
    current_plc_time = None

    # try to estimate latest PLC second seen
    with bucket_lock:
        if not bucket_store:
            return

        current_plc_time = max(bucket_store.keys())

        # flush everything older than latest-1
        keys_to_flush = [
            k for k in bucket_store.keys()
            if k < current_plc_time
        ]

        for k in keys_to_flush:
            buffer = bucket_store.pop(k)

            if len(buffer) == 0:
                continue

            avg_data = average_data(buffer)

            db_queue.put({
                "bucket": k,
                "coil_plc": avg_data.get("Coil_PLC"),
                "data": avg_data,
                "shift": get_shift_no(json.loads(MQTT_Shifts)),
                "plc_time": k
            })



def processing_worker():
    buffer = []
    window_start = datetime.fromtimestamp(time.time())
    json_shift = json.loads(MQTT_Shifts)
    
    data = None

    while True:
        try:
            # Non-blocking fetch
            topic, payload = data_queue.get()
           
            with current_Topiclock:
                current_Topic = topic
            data = safe_json_load(payload)
           
            if not data:
                continue
            buffer.append(data)
        except:
            continue  # no data, continue checking time

        #now = time.time()
        now  = plc_to_timestamp( data.get("Current_PLC_Time"), plctm_offset, True)

        # ⏱️ Time-based trigger (NOT data-based)
        if True:
            print(f"difference is {now - window_start   } seconds      ")

            if buffer:
                avg_data = average_data(buffer)
                buffer.clear()
                plc_tm =  avg_data.get("Current_PLC_Time")
                print(f"PLC Time: {plc_tm} -> {plc_to_timestamp(plc_tm,plctm_offset,True)}")

                if avg_data :
                    coil_id = avg_data.get("Coil_PLC")

                    if coil_id is None:   # only replace when truly missing / None
                        coil_id = "Default_coilId"

                    avg_data["Coil_PLC"] = coil_id
                    avg_data["Created_At"] = plc_to_timestamp(plc_tm,plctm_offset,True).strftime("%Y-%m-%d %H:%M:%S.%f")
                    db_queue.put({
                        "coil_plc": avg_data["Coil_PLC"],
                        "data": avg_data,
                        "shift": get_shift_no(json_shift),
                    })

                    # ===== EVENT PIPELINE =====
                    events = avg_data.get("Cframe_Event_Logs", [])

                    events_list = build_events_list(
                        events,
                        plc_to_timestamp,
                        plctm_offset
                    )

                    if events_list:
                        event_queue.put({
                            "events": events_list
                        })

            # 🔥 IMPORTANT: avoid drift
            #window_start = plc_to_timestamp( avg_data.get("Current_PLC_Time"), plctm_offset, True).timestamp()
            window_start = now

def batch_timer_flush():
    

    while True:
        time.sleep(0.1)

        # 🔥 runtime check (not just startup check)
        if BATCH_INSERT_ENABLED != "true":
            continue

        now = time.time()

        with batch_lock:
            if batch_buffer and (now - last_flush_time) >= BATCH_FLUSH_INTERVAL:
                db_queue.put({"__flush__": True})


def flush_batch(cursor, conn, table_coildata, json_coildata):
    global last_flush_time

    with batch_lock:
        if not batch_buffer:
            return

        bulk_insert(cursor, table_coildata, batch_buffer, json_coildata)
        conn.commit()

        print(f"[TIME FLUSH] {len(batch_buffer)} rows")

        batch_buffer.clear()
        last_flush_time = time.time()

def db_worker():
    conn = get_connection()
    cursor = conn.cursor()

    

    json_coilinfo = json.loads(MQTT_COILINFO_SCHEMA)
    json_coildata = json.loads(MQTT_COILDATA_SCHEMA)
           
    if SAVE_BATCH_CODE_INFO == "true":
        json_coilinfo["BatchCode_ID"] = "BIGINT"
        ensure_batch_code_table(cursor)

    ensure_table_schema(cursor, table_coilinfo, json_coilinfo, "Id")
    ensure_table_schema(cursor, table_coildata, json_coildata, "Id_Primary")


    conn.commit()

    while True:
        try:
            task = db_queue.get(timeout=1)
        except:
            task = None

        # ================= FORCE FLUSH =================
        if task and task.get("__flush__"):
            flush_batch(cursor, conn,table_coildata,)
            continue

        # ================= NORMAL FLOW =================
        if not task:
            continue

        if "Status"  in current_Topic or True:
            try:
                coil_plc = task["coil_plc"]
                data = task["data"]
                shift = task["shift"]

                with coil_lock:
                    if str(coil_plc) != str(coil_state["last_coil_plc"]):
                        print("New Coil:", coil_plc)

                        batch_code_id = None
                        
                        if SAVE_BATCH_CODE_INFO == "true":
                            batch_code_id = get_or_create_batch_code_id(cursor, coil_plc)
                            data["BatchCode_ID"] = batch_code_id

                        

                        coil_id = insert_coilinfo(
                            cursor, table_coilinfo, data, json_coilinfo
                        )

                        coil_state["last_coil_plc"] = coil_plc
                        coil_state["current_coil_id"] = coil_id
                        coil_state["current_batch_code_id"] = batch_code_id


                    current_coil_id = coil_state["current_coil_id"]
                    current_batch_code_id = coil_state["current_batch_code_id"]

                if current_coil_id is None:
                    continue

                data["coil_id_Forg_key"] = current_coil_id
                data["Shift_No"] = shift

                if BATCH_INSERT_ENABLED == "true":
                    
                    data["Created_At"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

                    with batch_lock:
                        batch_buffer.append(data)

                        now = time.time()

                        if len(batch_buffer) >= BATCH_SIZE:
                            bulk_insert(cursor, table_coildata, batch_buffer, json_coildata)
                            conn.commit()
                            print(f"[SIZE FLUSH] {len(batch_buffer)} rows")
                            batch_buffer.clear()
                            last_flush_time = now

                else:
                    insert_dynamic(cursor, table_coildata, data, json_coildata)
                    conn.commit()

            except Exception as e:
                print("DB Error:", e)
                logger.error(f"DB Error: {e} - Task: {task}")
        else :
            print("Further Logic will be added here for other topics")


        

def event_db_worker():
    conn = get_connection()
    cursor = conn.cursor()
    table_event_logs_schema_json = json.loads(table_event_logs_schema)
    ensure_table_schema(cursor,table_event_logs,table_event_logs_schema_json,"Id")

    while True:
        data = event_queue.get()

        try:
            print("RAW DATA:", type(data))

            # If data is string JSON
            if isinstance(data, str):
                data = json.loads(data)

            payload = json.dumps(data["events"], ensure_ascii=False)

            # Escape single quotes
            payload_safe = payload.replace("'", "''")

            query = f"""
            INSERT INTO {table_event_logs} (events_json)
            VALUES ('{payload_safe}')
            """

            #print(f"Executing query: {query}")

            cursor.execute(query)
            conn.commit()

            print("[EVENT STORED CLEAN]")

        except Exception as e:
            print("Event DB Error:", e)
            logging.error(f"Event DB Error: {e} - Data: {data}")









