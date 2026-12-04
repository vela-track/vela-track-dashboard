# 🦀 Vela Track Dashboard

High-performance **Rust** microservice and real-time web interface for the **[Vela Track](https://github.com/vela-track)** ecosystem. It subscribes to the MQTT broker, aggregates incoming telemetry from up to 100 sailboats into **200ms** batches, and streams updates to connected browsers via **Server-Sent Events (SSE)**.

---

## ⚡ Internal Architecture

* **Backend (`Axum` + `Tokio` + `rumqttc`):**
  * Maintains a **single persistent MQTTS connection** subscribed to `frota/#`.
  * Buffers incoming messages (100 msg/s) in memory and broadcasts a JSON array every **200ms** (5 batches/s) via `tokio::sync::broadcast`.
  * Average memory footprint: **~15 MB RAM** (runs smoothly in a 256 MB Cloud Run container).
* **Frontend (`HTML5` + `JavaScript`):**
  * Embedded directly into the compiled Rust binary via `include_str!`.
  * Uses the native browser `EventSource` API with automatic reconnection.

---

## 🛠️ Environment Variables

| Variable | Description | Example |
| :--- | :--- | :--- |
| `MQTT_HOST` | EMQX Cloud broker endpoint | `://emqxsl.com` |
| `MQTT_PORT` | MQTTS (TLS) port | `8883` |
| `MQTT_USER` | Consumer username (Subscribe-only) | `backend_consumer` |
| `MQTT_PASS` | Password injected via Google Secret Manager | `********` |
| `PORT` | HTTP server listening port | `8080` |

---

## 💻 Running Locally

1. Clone the repository:
   ```bash
   git clone https://github.com/dashboard.git
   cd dashboard
   ```
2. Export the environment variables and start the service with Cargo:
   ```bash
   export MQTT_HOST="://emqxsl.com"
   export MQTT_USER="backend_consumer"
   export MQTT_PASS="your-password"

   cargo run --release
   ```
3. Open `http://localhost:8080` in your browser.

---

## 🐳 Building the Docker Image

The `Dockerfile` uses a multi-stage build with `rustls` (zero system OpenSSL dependencies), producing a final container image of **~15 MB**:

```bash
gcloud builds submit --tag "$REGION-docker.pkg.dev/$PROJECT_ID/vela-track-apps/vela-track-dashboard:0.1.1" --project=$PROJECT_ID
```
