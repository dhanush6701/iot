# Sovereign IoT Platform

## Quickstart

### 1. Generate MQTT password file
```bash
rm -rf configs/mosquitto/passwd
docker run --rm eclipse-mosquitto:2.0 \
  sh -c "mosquitto_passwd -c -b /tmp/passwd iot_device devicepass && cat /tmp/passwd" \
  > configs/mosquitto/passwd
```

### 2. Start all 13 services
```bash
docker rm -f $(docker ps -aq) 2>/dev/null
docker compose up -d
```

### 3. Verify
```bash
docker compose ps
docker compose logs -f ingestion-service
```

### 4. Register a device
```bash
curl -X POST http://localhost/api/devices/register \
  -H "Content-Type: application/json" \
  -d '{"name": "sensor-lab-01"}'
```

### 5. Authenticate
```bash
curl -X POST http://localhost/api/devices/authenticate \
  -H "Content-Type: application/json" \
  -d '{"device_id": "<from above>", "api_key": "<from above>"}'
```

### 6. Open dashboards
- Grafana:    http://localhost:3000   (admin/admin)
- InfluxDB:   http://localhost:8086   (admin/adminpassword)
- Prometheus: http://localhost:9090

## Device Registry API Endpoints

| Method | Endpoint | Auth | Description |
|--------|----------|------|-------------|
| POST | /api/devices/register | No | Register new device |
| POST | /api/devices/authenticate | No | Get JWT token |
| GET | /api/devices | JWT | List all devices |
| GET | /api/devices/:id | JWT | Get device info |
| PATCH | /api/devices/:id/status | JWT | Activate/deactivate |
| GET | /api/devices/:id/logs | JWT | Auth activity logs |
| DELETE | /api/devices/:id | JWT | Deregister device |
| GET | /api/stats | JWT | Device count stats |

## Architecture
```
Simulator -> MQTT -> Ingestion Service -> InfluxDB + Kafka -> Rules Engine
NGINX (API Gateway) -> Device Registry Service (Node.js + PostgreSQL)
Prometheus + Grafana (monitoring)
```
