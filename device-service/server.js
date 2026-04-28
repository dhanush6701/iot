// ─────────────────────────────────────────────────────────────
// Device Registry Service — Node.js + Express + PostgreSQL
// Manages device registration, authentication, and lifecycle
// ─────────────────────────────────────────────────────────────

const express  = require("express");
const { Pool } = require("pg");
const bcrypt   = require("bcrypt");
const jwt      = require("jsonwebtoken");
const crypto   = require("crypto");

const app = express();
app.use(express.json());

// ── DB Connection Pool ─────────────────────────────────────
const pool = new Pool({
  host:     process.env.DB_HOST     || "localhost",
  port:     parseInt(process.env.DB_PORT) || 5432,
  database: process.env.DB_NAME     || "iot_registry",
  user:     process.env.DB_USER     || "iot_user",
  password: process.env.DB_PASS     || "iot_secret",
  max: 10,
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 2000,
});

const JWT_SECRET = process.env.JWT_SECRET || "dev_secret";

// ── DB Schema Init ─────────────────────────────────────────
async function initDB() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS devices (
      id           SERIAL PRIMARY KEY,
      device_id    VARCHAR(64)  UNIQUE NOT NULL,
      name         VARCHAR(128) NOT NULL,
      api_key_hash VARCHAR(256) NOT NULL,
      status       VARCHAR(16)  DEFAULT 'active'
                   CHECK(status IN ('active','inactive')),
      created_at   TIMESTAMPTZ  DEFAULT NOW(),
      last_seen    TIMESTAMPTZ
    );

    CREATE TABLE IF NOT EXISTS device_logs (
      id         SERIAL PRIMARY KEY,
      device_id  VARCHAR(64) REFERENCES devices(device_id),
      event      VARCHAR(64),
      ip_address VARCHAR(45),
      created_at TIMESTAMPTZ DEFAULT NOW()
    );
  `);
  console.log("DB schema initialized");
}

// ── Middleware: Verify JWT ─────────────────────────────────
function authMiddleware(req, res, next) {
  const authHeader = req.headers["authorization"];
  if (!authHeader || !authHeader.startsWith("Bearer ")) {
    return res.status(401).json({ error: "No token provided" });
  }
  const token = authHeader.split(" ")[1];
  try {
    req.user = jwt.verify(token, JWT_SECRET);
    next();
  } catch (err) {
    if (err.name === "TokenExpiredError") {
      return res.status(401).json({ error: "Token expired" });
    }
    res.status(403).json({ error: "Invalid token" });
  }
}

// ── POST /api/devices/register ─────────────────────────────
app.post("/api/devices/register", async (req, res) => {
  try {
    const { name } = req.body;
    if (!name || typeof name !== "string" || name.trim().length === 0) {
      return res.status(400).json({ error: "name is required" });
    }
    const device_id = "dev_" + crypto.randomBytes(8).toString("hex");
    const api_key   = crypto.randomBytes(32).toString("hex");
    const hash      = await bcrypt.hash(api_key, 10);

    await pool.query(
      "INSERT INTO devices (device_id, name, api_key_hash) VALUES ($1, $2, $3)",
      [device_id, name.trim(), hash]
    );
    await pool.query(
      "INSERT INTO device_logs (device_id, event, ip_address) VALUES ($1, $2, $3)",
      [device_id, "REGISTERED", req.ip]
    );

    res.status(201).json({ message: "Device registered successfully", device_id, api_key });
  } catch (err) {
    if (err.code === "23505") return res.status(409).json({ error: "Device ID conflict" });
    console.error("Register error:", err);
    res.status(500).json({ error: "Internal server error" });
  }
});

// ── POST /api/devices/authenticate ────────────────────────
app.post("/api/devices/authenticate", async (req, res) => {
  try {
    const { device_id, api_key } = req.body;
    if (!device_id || !api_key) {
      return res.status(400).json({ error: "device_id and api_key are required" });
    }
    const result = await pool.query(
      "SELECT * FROM devices WHERE device_id = $1 AND status = 'active'",
      [device_id]
    );
    if (!result.rows.length) {
      return res.status(404).json({ error: "Device not found or inactive" });
    }
    const device = result.rows[0];
    const valid  = await bcrypt.compare(api_key, device.api_key_hash);
    if (!valid) {
      await pool.query(
        "INSERT INTO device_logs (device_id, event, ip_address) VALUES ($1, $2, $3)",
        [device_id, "AUTH_FAILED", req.ip]
      );
      return res.status(401).json({ error: "Invalid API key" });
    }
    await pool.query("UPDATE devices SET last_seen = NOW() WHERE device_id = $1", [device_id]);
    await pool.query(
      "INSERT INTO device_logs (device_id, event, ip_address) VALUES ($1, $2, $3)",
      [device_id, "AUTH_SUCCESS", req.ip]
    );
    const token = jwt.sign({ device_id, name: device.name }, JWT_SECRET, { expiresIn: "24h" });
    res.json({ token, expires_in: "24h" });
  } catch (err) {
    console.error("Auth error:", err);
    res.status(500).json({ error: "Internal server error" });
  }
});

// ── GET /api/devices ───────────────────────────────────────
app.get("/api/devices", authMiddleware, async (req, res) => {
  try {
    const result = await pool.query(
      "SELECT device_id, name, status, created_at, last_seen FROM devices ORDER BY created_at DESC"
    );
    res.json(result.rows);
  } catch (err) {
    res.status(500).json({ error: "Internal server error" });
  }
});

// ── GET /api/devices/:device_id ────────────────────────────
app.get("/api/devices/:device_id", authMiddleware, async (req, res) => {
  try {
    const result = await pool.query(
      "SELECT device_id, name, status, created_at, last_seen FROM devices WHERE device_id = $1",
      [req.params.device_id]
    );
    if (!result.rows.length) return res.status(404).json({ error: "Device not found" });
    res.json(result.rows[0]);
  } catch (err) {
    res.status(500).json({ error: "Internal server error" });
  }
});

// ── PATCH /api/devices/:device_id/status ──────────────────
app.patch("/api/devices/:device_id/status", authMiddleware, async (req, res) => {
  try {
    const { status } = req.body;
    if (!["active", "inactive"].includes(status)) {
      return res.status(400).json({ error: "status must be 'active' or 'inactive'" });
    }
    const result = await pool.query(
      "UPDATE devices SET status = $1 WHERE device_id = $2 RETURNING device_id, name, status",
      [status, req.params.device_id]
    );
    if (!result.rows.length) return res.status(404).json({ error: "Device not found" });
    res.json({ message: "Status updated", device: result.rows[0] });
  } catch (err) {
    res.status(500).json({ error: "Internal server error" });
  }
});

// ── GET /api/devices/:device_id/logs ──────────────────────
app.get("/api/devices/:device_id/logs", authMiddleware, async (req, res) => {
  try {
    const result = await pool.query(
      "SELECT event, ip_address, created_at FROM device_logs WHERE device_id = $1 ORDER BY created_at DESC LIMIT 50",
      [req.params.device_id]
    );
    res.json(result.rows);
  } catch (err) {
    res.status(500).json({ error: "Internal server error" });
  }
});

// ── DELETE /api/devices/:device_id ────────────────────────
app.delete("/api/devices/:device_id", authMiddleware, async (req, res) => {
  try {
    await pool.query("UPDATE devices SET status = 'inactive' WHERE device_id = $1", [req.params.device_id]);
    await pool.query(
      "INSERT INTO device_logs (device_id, event, ip_address) VALUES ($1, $2, $3)",
      [req.params.device_id, "DEREGISTERED", req.ip]
    );
    res.json({ message: "Device deregistered" });
  } catch (err) {
    res.status(500).json({ error: "Internal server error" });
  }
});

// ── GET /health ────────────────────────────────────────────
app.get("/health", async (req, res) => {
  try {
    await pool.query("SELECT 1");
    res.json({ status: "ok", db: "connected" });
  } catch {
    res.status(503).json({ status: "error", db: "disconnected" });
  }
});

// ── GET /api/stats ─────────────────────────────────────────
app.get("/api/stats", authMiddleware, async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT
        COUNT(*) FILTER (WHERE status='active')   AS active_devices,
        COUNT(*) FILTER (WHERE status='inactive') AS inactive_devices,
        COUNT(*) AS total_devices
      FROM devices
    `);
    res.json(result.rows[0]);
  } catch (err) {
    res.status(500).json({ error: "Internal server error" });
  }
});

// ── Start ──────────────────────────────────────────────────
const PORT = process.env.PORT || 4000;
initDB().then(() => {
  app.listen(PORT, () => {
    console.log("Device Registry Service running on port " + PORT);
  });
}).catch(err => {
  console.error("DB init failed:", err);
  process.exit(1);
});
