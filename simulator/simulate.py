import os, json, time, random, logging, threading
import paho.mqtt.client as mqtt

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

MQTT_HOST=os.getenv("MQTT_HOST","localhost"); MQTT_PORT=int(os.getenv("MQTT_PORT",1883))
MQTT_USER=os.getenv("MQTT_USER","iot_device"); MQTT_PASS=os.getenv("MQTT_PASS","devicepass")
DEVICE_COUNT=int(os.getenv("DEVICE_COUNT",10)); PUBLISH_INTERVAL=int(os.getenv("PUBLISH_INTERVAL",5))

class SensorState:
    def __init__(self, device_id):
        self.device_id=device_id; self.temperature=random.uniform(20,30); self.humidity=random.uniform(40,70)
    def next_reading(self):
        self.temperature+=random.uniform(-0.5,0.5); self.humidity+=random.uniform(-1,1)
        if random.random()<0.05: self.temperature+=random.uniform(8,15)
        if random.random()<0.03: self.humidity-=random.uniform(15,25)
        self.temperature=max(10,min(self.temperature,55)); self.humidity=max(5,min(self.humidity,95))
        return {"device_id":self.device_id,"temperature":round(self.temperature,2),"humidity":round(self.humidity,2)}

def run_device(device_id):
    client=mqtt.Client(client_id=f"sim-{device_id}"); client.username_pw_set(MQTT_USER,MQTT_PASS)
    connected=threading.Event()
    def on_connect(c,ud,flags,rc):
        if rc==0: connected.set()
    client.on_connect=on_connect; client.connect(MQTT_HOST,MQTT_PORT,keepalive=60); client.loop_start()
    connected.wait(timeout=10)
    sensor=SensorState(device_id)
    while True:
        payload=sensor.next_reading()
        client.publish(f"devices/{device_id}/data", json.dumps(payload), qos=1)
        log.info(f"{device_id} -> {payload}")
        time.sleep(PUBLISH_INTERVAL)

if __name__=="__main__":
    log.info(f"Starting {DEVICE_COUNT} simulated devices")
    for i in range(1,DEVICE_COUNT+1):
        threading.Thread(target=run_device,args=(f"dev_{i:04d}",),daemon=True).start()
        time.sleep(0.2)
    threading.Event().wait()
