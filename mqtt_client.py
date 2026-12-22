# print("purpose - " \
# "👉 Connects to MQTT broker and receives data" \
# "Connect to broker -- hivemq" \
# "subscribe to the topic" \
# "Recives message" \
# "pushes data to Queue")

import json
import logging


import paho.mqtt.client as mqtt
from config import MQTT_BROKER, MQTT_PORT,MQTT_TOPIC2
from worker import data_queue
import datetime
import time
import random
from config import Min_Mqtt_Payload_Gap_Seconds


last_msg_time = 0
MIN_GAP = Min_Mqtt_Payload_Gap_Seconds   # gap between each payload read.
sample_payload = {"Thickness_Averages":1944.3583984375,"STDZ_VOLT":57717,"CAL_SWITCH":5000,"SETPOINT":389.0,"CAL_GAIN":1.0,"AO1_MAX":100,"AO2_MAX":5000,"Set_Encoder_Counts_For_Onsheet":0,"AVERAGE_TIME_MS":1000,"SLIDE_AVG":1,"movement_timeout_ms":50000,"shutter_timeout_ms":0,"standardize_timeout_ms":50000,"standardize_delay_ms":1000,"standardize_interval_ms":10000,"scanner_mode_status":0,"scanner_mode_command":0,"shutter_status":False,"shutter_command":False,"temprature_compensation_enable":False,"Encoder_Counts":2,"Sensor1_Counts":65528,"set_recipe_item":1,"get_recipe_item":1,"Line_Speed_Hardwired_MAX":100,"Line_Speed_Hardwired_MIN":50,"temp_comp_factor":0,"USL":0,"LSL":0,"Source_Temp_Control_DO":False,"Source_Temp_PLC":0.0,"Source_temp_Max_RANGE":0,"Temp_High_Alarm":0,"Temp_DO_Out_Tolerance":0,"Line_Speed_PLC":500.0,"Length_PLC":16693.0,"Coil_PLC":"5","Standardize_Percent":1000,"Last_Standardize_Time":-1158012391,"Current_PLC_Time":-1157862991,"Hardware_Forward_Proxy_Status":False,"Hardware_Backward_Proxy_Status":True,"Auto_Standardize_Option":2,"Sheet_width_PLC":0,"Operator_Name_PLC":"","RECIPE_TABLE_ARRAY":[3910000,7950000,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,6966,4872,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,10000,0,0,0,0,0,0],"temprature_compensation_table":[110000,120000,0,0,0,10000,20000,0,0,10000,10000,250000,0,0,0,0,0,0,0,0],"RECIPE_TABLE_ARRAY1":[3910000,7950000,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,6966,4872,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,10000,0,0,0,0,0,0],"RECIPE_LIST":["sweti","pawan","Recipe_3","Recipe_4","Recipe_5","Recipe_6","Recipe_7","Recipe_8","Recipe_9","Recipe_10","Recipe_11","Recipe_12","Recipe_13","Recipe_14","Recipe_15","Recipe_16","Recipe_17","Recipe_18","Recipe_19","Recipe_20","Recipe_21","Recipe_22","Recipe_23","Recipe_24","Recipe_25"],"Cframe_Event_Logs":["Standardized Failed-Timed Out","Standardized Failed-Timed Out","Standardized Failed-Timed Out","Standardized Failed-Timed Out","Standardized Failed-Timed Out","Standardized Failed-Timed Out","Standardized Failed-Timed Out","Standardized Failed-Timed Out","Standardized Failed-Timed Out","Standardized Failed-Timed Out","Standardized Failed-Timed Out","Standardized Failed-Timed Out","Standardized Failed-Timed Out","Standardized Failed-Timed Out","Standardized Failed-Timed Out","-1488080201- Onsheet - Movement Error","-1487979539- Park - Movement Error","-1487942443- Onsheet - Movement Error","-1487869865- Park - Movement Error","-1487579993- Onsheet - Movement Error","-1487492255- Park - Movement Error","-1487357291- Onsheet - Movement Error","-1487266021- Park - Movement Error","-1487214823- Onsheet - Movement Error","-1487110139- Park - Movement Error","-1487047653- Onsheet - Movement Error","-1487028961- Park - Movement Error","-1486981881- Onsheet - Movement Error","-1486918483- Park - Movement Error","-1486842261- Onsheet - Movement Error","-1483178905-Park-Movement_Error","-1483160505-Start_Movement_Error","-1483143569-Start_Movement_Error","-1483136735-Start_Movement_Error","-1483102811-Start_Movement_Error","-1483066771-Park-Movement_Error","-1483049133-Start_Movement_Error","-1482991575-Start_Movement_Error","-1482933495-Start_Movement_Error","-1482870779-Start_Movement_Error","-1482845427-Park-Movement_Error","-1482825141-Start_Movement_Error","-1482817733-Start_Movement_Error","-1482807421-Onsheet-Movement_Error","-1482789261-Park-Movement_Error","-1482771103-Start_Movement_Error","-1482764023-Start_Movement_Error","-1482757959-Onsheet-Movement_Error","-1482712201-Park-Movement_Error","-1482665897-Start_Movement_Error","-1482523645-Start_Movement_Error","-1482354235-Start_Movement_Error","-1418031353-Stdz_Fail_Timed_Out","-1401584917-Stdz_Fail_Timed_Out","-1401572503-Stdz_Fail_Timed_Out","-1401531919-Stdz_Fail_Timed_Out","-1401441129-Stdz_Fail_Timed_Out","-1401062913-Stdz_Fail_Timed_Out","-1400958915-Stdz_Fail_Timed_Out","-1400941859-Stdz_Fail_Timed_Out","-1400929281-Stdz_Fail_Timed_Out","-1398350249-Park-Movement_Error","-1398255993-Park-Movement_Error","-1398221415-Park-Movement_Error","-1398192231-Park-Movement_Error","-1398154673-Park-Movement_Error","-1396415557-Park-Movement_Error","-1396151101-Park-Movement_Error","-1396038289-Park-Movement_Error","-1233128347-Park-Movement_Error","-1233026391-Park-Movement_Error","-1232108937-Park-Movement_Error","-1231138897-Park-Movement_Error","-1230822349-Park-Movement_Error","-1230282023-Park-Movement_Error","-1230167841-Park-Movement_Error","-1228631321-Park-Movement_Error","","","","","","","","","","","","","","","","","","","","","","",""]}

def on_connect(client, userdata, flags, rc):

    if(rc== 0):
        logging.info("Connected to MQTT Broker")
        print("Connected to MQTT Broker")
        #client.subscribe(MQTT_TOPIC1)
        client.subscribe(MQTT_TOPIC2)
        logging.info(f"Subscribed to topic: {MQTT_TOPIC2}")

    else :
          print(f"connection  to MQTT Broker failed with code {rc}")
          logging.error(f"Connection to MQTT Broker failed with code {rc}")


def start_mock_data(interval=1):
    topic = "mock/topic"
    plc_time = sample_payload["Current_PLC_Time"]

    print(interval)

    while True:
        payload_copy = sample_payload.copy()

        # simulate PLC time increasing
        plc_time += (interval * 1000)  # +1 second in ms
        payload_copy["Current_PLC_Time"] = plc_time
        #payload_copy["Thickness_Averages"] = random.uniform(1800, 2000)
        #payload_copy["Line_Speed_PLC"] = random.uniform(400, 600)

        payload_copy["Thickness_Averages"] = round(random.uniform(1800, 2000), 2)
        payload_copy["Line_Speed_PLC"] = round(random.uniform(400, 600), 2)



        payload = json.dumps(payload_copy)

        data_queue.put((topic, payload))

        print(f"[MOCK] Sent PLC time: {plc_time}  Payload: {payload[:50]}...")  # Log first 50 chars

        time.sleep(interval)
    

def on_message(client, userdata, msg):    
    global last_msg_time

    now = time.time()

    if now - last_msg_time < MIN_GAP:
        return  # 🔥 DROP or SKIP fast messages

    last_msg_time = now

    try:
        payload = msg.payload.decode()
        topic = msg.topic

        print(f"Received message on topic {topic}: {payload[:50]}...")  # Log first 50 chars

        data_queue.put((topic, payload))
    except Exception as e:
        logging.error(f"Error processing message: {e}")


def start_mqtt():
    while True:
        try:

            client = mqtt.Client()

            client.on_connect = on_connect
            client.on_message = on_message

            client.connect(MQTT_BROKER, MQTT_PORT, 60)
            client.loop_forever()

        except Exception as e:
            current_time = time.strftime("%Y-%m-%d %H:%M:%S") + f".{int(time.time()*1000)%1000:03d}"
            
            print(f"[{current_time}] Failed to connect: {e} \n")
            print(f" Retrying after 1 minute...\n")
            logging.error(f"Failed to connect: {e}")
            time.sleep(60)