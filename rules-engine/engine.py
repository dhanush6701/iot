import os, json, logging, asyncio
from datetime import datetime, timezone
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

KAFKA_BROKER       = os.getenv("KAFKA_BROKER","localhost:9092")
KAFKA_TOPIC_IN     = os.getenv("KAFKA_TOPIC_IN","sensor-data")
KAFKA_TOPIC_ALERTS = os.getenv("KAFKA_TOPIC_ALERTS","alerts")
TEMP_HIGH  = float(os.getenv("ALERT_TEMP_THRESHOLD",35.0))
HUMID_LOW  = float(os.getenv("ALERT_HUMIDITY_THRESHOLD",20.0))

RULES = [
    {"name":"HIGH_TEMPERATURE","severity":"CRITICAL",
     "condition": lambda d: d.get("temperature",0) > TEMP_HIGH,
     "message":   lambda d: f"Temperature {d['temperature']}C exceeds {TEMP_HIGH}C"},
    {"name":"LOW_HUMIDITY","severity":"WARNING",
     "condition": lambda d: d.get("humidity",100) < HUMID_LOW,
     "message":   lambda d: f"Humidity {d['humidity']}% below {HUMID_LOW}%"},
    {"name":"COMBINED_CRITICAL","severity":"CRITICAL",
     "condition": lambda d: d.get("temperature",0)>TEMP_HIGH and d.get("humidity",100)<HUMID_LOW,
     "message":   lambda d: "Combined critical: high temp + low humidity"},
]

def evaluate(data):
    alerts=[]
    for rule in RULES:
        try:
            if rule["condition"](data):
                alerts.append({"rule":rule["name"],"severity":rule["severity"],
                    "device_id":data.get("device_id","unknown"),
                    "message":rule["message"](data),"data":data,
                    "ts":datetime.now(timezone.utc).isoformat()})
                log.warning(f"ALERT [{rule['severity']}] {rule['name']}")
        except Exception as e:
            log.error(f"Rule eval error: {e}")
    return alerts

async def run():
    consumer = AIOKafkaConsumer(KAFKA_TOPIC_IN, bootstrap_servers=KAFKA_BROKER,
        group_id="rules-engine-group", auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode()))
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode())
    await consumer.start(); await producer.start()
    log.info(f"Rules engine listening on [{KAFKA_TOPIC_IN}]")
    try:
        async for msg in consumer:
            for alert in evaluate(msg.value):
                await producer.send(KAFKA_TOPIC_ALERTS, alert)
    finally:
        await consumer.stop(); await producer.stop()

if __name__ == "__main__":
    asyncio.run(run())
