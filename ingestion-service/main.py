import os, json, asyncio, logging
from datetime import datetime, timezone
import paho.mqtt.client as mqtt
from aiokafka import AIOKafkaProducer
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from fastapi import FastAPI
import uvicorn

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

MQTT_HOST=os.getenv("MQTT_HOST","localhost"); MQTT_PORT=int(os.getenv("MQTT_PORT",1883))
MQTT_USER=os.getenv("MQTT_USER","iot_device"); MQTT_PASS=os.getenv("MQTT_PASS","devicepass")
KAFKA_BROKER=os.getenv("KAFKA_BROKER","localhost:9092"); KAFKA_TOPIC="sensor-data"
INFLUX_URL=os.getenv("INFLUX_URL","http://localhost:8086")
INFLUX_TOKEN=os.getenv("INFLUX_TOKEN","my-super-secret-token")
INFLUX_ORG=os.getenv("INFLUX_ORG","iot-org"); INFLUX_BUCKET=os.getenv("INFLUX_BUCKET","sensor-data")

kafka_producer=None; influx_write_api=None; main_loop=None
app=FastAPI(title="IoT Ingestion Service")

def get_influx_writer():
    client=InfluxDBClient(url=INFLUX_URL,token=INFLUX_TOKEN,org=INFLUX_ORG)
    return client.write_api(write_options=SYNCHRONOUS)

def validate_payload(raw):
    try:
        data=json.loads(raw)
        assert "device_id" in data
        assert isinstance(data.get("temperature"),(int,float))
        assert isinstance(data.get("humidity"),(int,float))
        return data
    except Exception as e:
        log.warning(f"Invalid payload: {e}"); return None

def write_to_influx(data):
    point=(Point("sensor_reading").tag("device_id",data["device_id"])
           .field("temperature",float(data["temperature"]))
           .field("humidity",float(data["humidity"]))
           .time(datetime.now(timezone.utc),WritePrecision.NS))
    influx_write_api.write(bucket=INFLUX_BUCKET,org=INFLUX_ORG,record=point)
    log.info(f"InfluxDB write: {data['device_id']} temp={data['temperature']}")

def on_connect(client,userdata,flags,rc):
    if rc==0:
        log.info("Connected to MQTT broker"); client.subscribe("devices/+/data")
    else: log.error(f"MQTT connect failed rc={rc}")

def on_message(client,userdata,msg):
    raw=msg.payload.decode("utf-8")
    log.info(f"MQTT [{msg.topic}]: {raw}")
    data=validate_payload(raw)
    if not data: return
    try: write_to_influx(data)
    except Exception as e: log.error(f"InfluxDB error: {e}")
    if main_loop and main_loop.is_running():
        asyncio.run_coroutine_threadsafe(
            kafka_producer.send(KAFKA_TOPIC,json.dumps(data).encode()),loop=main_loop)

@app.on_event("startup")
async def startup():
    global kafka_producer,influx_write_api,main_loop
    main_loop=asyncio.get_event_loop()
    for attempt in range(1,11):
        try:
            kafka_producer=AIOKafkaProducer(bootstrap_servers=KAFKA_BROKER)
            await kafka_producer.start(); log.info("Kafka producer started"); break
        except Exception as e:
            log.warning(f"Kafka not ready ({attempt}/10): {e}")
            if attempt==10: raise
            await asyncio.sleep(5)
    influx_write_api=get_influx_writer(); log.info("InfluxDB writer ready")
    client=mqtt.Client(client_id="ingestion-service")
    client.username_pw_set(MQTT_USER,MQTT_PASS)
    client.on_connect=on_connect; client.on_message=on_message
    client.connect_async(MQTT_HOST,MQTT_PORT); client.loop_start()
    log.info("MQTT client loop started")

@app.on_event("shutdown")
async def shutdown():
    if kafka_producer: await kafka_producer.stop()

@app.get("/health")
def health(): return {"status":"ok"}
