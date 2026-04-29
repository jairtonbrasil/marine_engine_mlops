# Marine Engine MLOps — Real-Time Predictive Maintenance for Naval Diesel Engines

> **Detecting failures before they happen, at sea, where downtime is not an option.**

An end-to-end MLOps ecosystem that ingests live sensor telemetry from marine diesel engines, runs real-time fault classification through a LightGBM pipeline, and pushes actionable diagnostics to a live dashboard — all orchestrated through event-driven microservices.

---

## The Problem

A single undetected failure in a marine diesel engine at open sea can cost **$50,000–$250,000/day** in vessel downtime, not counting environmental hazards and crew safety risks. Traditional maintenance is either *reactive* (fix it after it breaks) or *calendar-based* (replace parts at fixed intervals regardless of actual wear).

**This system replaces both with real-time, condition-based monitoring.** It continuously classifies the engine state across 8 diagnostic categories by analyzing 15 critical sensors at 1 Hz, delivering sub-second fault detection with confidence scores to the engineering bridge.

---

## Architecture Overview

The system follows a **fully decoupled, event-driven microservice architecture**. No component knows about any other — they communicate exclusively through Kafka topics. This means any service can be replaced, scaled, or restarted independently without cascading failures.

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                         MARINE ENGINE MLOps PLATFORM                          │
├─────────────────────────────────────────────────────────────────────────────────┤
│                                                                                 │
│   ┌──────────────┐     ┌─────────────┐     ┌──────────────┐     ┌───────────┐  │
│   │   SIMULATOR   │────▶│    KAFKA     │────▶│  ML WORKER   │────▶│   KAFKA   │  │
│   │  (Producer)   │     │ raw_telemetry│     │ (Inference)  │     │  engine_  │  │
│   │              │     │    Topic     │     │              │     │diagnostics│  │
│   └──────────────┘     └──────┬──────┘     └──────┬───────┘     └─────┬─────┘  │
│                               │                   │                   │        │
│                               ▼                   ▼                   ▼        │
│                        ┌─────────────┐     ┌──────────┐        ┌───────────┐   │
│                        │  DB WRITER  │     │  REDIS   │        │  FastAPI   │   │
│                        │  (Service)  │     │ (Buffer) │        │ WebSocket  │   │
│                        └──────┬──────┘     └──────────┘        └─────┬─────┘   │
│                               │                                      │         │
│                               ▼                                      ▼         │
│                        ┌─────────────┐                         ┌───────────┐   │
│                        │ TIMESCALEDB │                         │  React    │   │
│                        │ (Analytical)│                         │ Dashboard │   │
│                        └─────────────┘                         └───────────┘   │
└─────────────────────────────────────────────────────────────────────────────────┘
```

**Key design constraint:** The Simulator does not know the Model exists. The Model does not know the API exists. This is by design — Kafka is the nervous system, and each service is a self-contained unit.

---

## Data Pipeline — End to End

The pipeline operates as a continuous stream with **six stages**, each isolated and independently scalable:

### Stage 1 — Sensor Simulation (Producer)

```
CSV Dataset (10,000 rows) ──▶ Pydantic Validation ──▶ Kafka Topic: raw_telemetry
```

The `RawSensorReplayer` reads the historical fault dataset row-by-row at **1 Hz** (simulating real-time sensor ingestion). Each row is validated against the `EngineTelemetry` Pydantic schema before being serialized to JSON and published to the `raw_telemetry` Kafka topic.

**Critical detail:** The `Fault_Label` column is intentionally **never** sent to Kafka. It exists only in the CSV for offline validation. The ML Worker must classify blind.

### Stage 2 — Event Streaming (Kafka Backbone)

```
raw_telemetry ──▶ [Consumer Group: ML Worker] ──▶ engine_diagnostics
```

Kafka acts as a durable, ordered, replayable event log between the sensor layer and the inference layer. Two topics are used:

| Topic | Direction | Payload |
|-------|-----------|---------|
| `raw_telemetry` | Simulator → ML Worker | 15 sensor readings + timestamp |
| `engine_diagnostics` | ML Worker → FastAPI | Diagnosis, confidence, health score |

### Stage 3 — ML Inference (Worker)

```
Kafka Message ──▶ Redis Buffer ──▶ Feature Extraction ──▶ LightGBM Pipeline ──▶ Kafka Broadcast
```

The `InferenceWorker` is the computational core. For each incoming telemetry message it:

1. **Buffers** the reading in Redis (maintains a 15-sample sliding window via `LPUSH` + `LTRIM`).
2. **Extracts** the latest sensor vector from the buffer.
3. **Predicts** using the serialized LightGBM pipeline (`StandardScaler` → `LGBMClassifier`), which outputs probability distributions over all 8 fault classes.
4. **Computes** the diagnosis (argmax of probabilities), confidence score, and health score (`P(healthy) × 100`).
5. **Broadcasts** the structured diagnostic payload to `engine_diagnostics`.

### Stage 4 — API Gateway (FastAPI + WebSocket)

```
Kafka: engine_diagnostics ──▶ FastAPI Consumer ──▶ WebSocket Push ──▶ Connected Clients
```

The FastAPI backend subscribes to `engine_diagnostics` and pushes each diagnostic event to all connected WebSocket clients in real-time. **No polling. No REST latency.** The dashboard receives updates the instant inference completes.

### Stage 5 — Visualization (React Dashboard)

```
WebSocket Connection ──▶ Real-time State Update ──▶ Live Charts & Alerts
```

A React + Vite frontend connects via WebSocket and renders live diagnostics including health gauges, fault classification, confidence scores, and time-series trend charts (Recharts).

### Stage 6 — Analytical Persistence (TimescaleDB)

```
Kafka Topics ──▶ DB Writer Service ──▶ Hypertables (TimescaleDB)
```

The `DB Writer` service acts as an independent observer. It listens to both raw telemetry and AI diagnostics, persisting them into **TimescaleDB**. This creates a "Black Box" recorder for the engine, enabling post-incident analysis, compliance reporting, and future model retraining cycles.

---

## Sensor Domains & Feature Space

The model ingests **15 physical features** organized across 3 engineering domains:

### Thermal Domain (Exhaust Gas Temperatures)

| Feature | Unit | Physical Meaning |
|---------|------|-----------------|
| `Cylinder1_Exhaust_Temp` | °C | EGT for Cylinder 1 |
| `Cylinder2_Exhaust_Temp` | °C | EGT for Cylinder 2 |
| `Cylinder3_Exhaust_Temp` | °C | EGT for Cylinder 3 |
| `Cylinder4_Exhaust_Temp` | °C | EGT for Cylinder 4 |

> Asymmetric EGT readings across cylinders are a classic early indicator of injection imbalance or turbocharger degradation.

### Mechanical Domain (Vibration Profile)

| Feature | Unit | Physical Meaning |
|---------|------|-----------------|
| `Vibration_X` | g | Lateral vibration axis |
| `Vibration_Y` | g | Vertical vibration axis |
| `Vibration_Z` | g | Axial (longitudinal) vibration |

> Tri-axial vibration signatures encode bearing wear, shaft misalignment, and structural resonance patterns.

### Fluids & Combustion Domain

| Feature | Unit | Physical Meaning |
|---------|------|-----------------|
| `Oil_Pressure` | bar | Lubrication system pressure |
| `Oil_Temp` | °C | Lubrication oil temperature |
| `Fuel_Flow` | L/h | Fuel injection flow rate |
| `Air_Pressure` | bar | Intake air (turbocharger output) |
| `Cylinder1_Pressure` | bar | Combustion pressure, Cyl 1 |
| `Cylinder2_Pressure` | bar | Combustion pressure, Cyl 2 |
| `Cylinder3_Pressure` | bar | Combustion pressure, Cyl 3 |
| `Cylinder4_Pressure` | bar | Combustion pressure, Cyl 4 |

---

## Fault Classification Taxonomy

The model classifies each telemetry reading into **1 of 8 states**:

| Code | Diagnosis | Severity | Typical Root Cause |
|------|-----------|----------|-------------------|
| `0` | ✅ Normal Operation | — | Healthy engine |
| `1` | 🔴 Fuel Injection Fault | High | Clogged injectors, fuel pump degradation |
| `2` | 🔴 Cylinder Pressure Loss | High | Piston ring wear, valve leakage |
| `3` | 🔴 Exhaust Gas Overheating | Critical | Cooling failure, excessive load |
| `4` | 🔴 Bearing/Vibration Fault | Critical | Bearing wear, shaft misalignment |
| `5` | 🔴 Lubrication Oil Degradation | High | Oil contamination, filter clogging |
| `6` | 🔴 Turbocharger Failure | Critical | Turbo bearing damage, fouling |
| `7` | 🔴 Mixed Fault | Critical | Multiple concurrent degradations |

---

## ML Development & Decision Making

The model development process followed strict time-series best practices to ensure real-world reliability.

### Temporal Feature Engineering (Memory)
Unlike static classifiers, marine engines exhibit degradation patterns over time. We implemented **Lag Features** (`n_lags=5`) creating a 5-second "memory" for the model. This allows the LightGBM classifier to detect not just threshold violations, but also **rates of change** and **vibration trends**.

### Validation Strategy (No Shuffling)
To prevent **Data Leakage**, we abandoned random cross-validation. Instead, we used:
*   **Chronological Split**: 80/20 train/test split preserving the temporal order.
*   **TimeSeriesSplit**: 3-fold chronological cross-validation during tuning.
*   **Leakage Prevention**: Scalers were fit *strictly* on training data and applied to test data.

### Handling Class Imbalance
With "Normal Operation" accounting for ~65% of the dataset, the model uses `class_weight='balanced'`. This ensures the minority fault classes (each ~5%) receive equal importance during the gradient boosting optimization, preventing the model from becoming biased towards "Normal" states.

### Hyperparameter Optimization
We utilized **Optuna** to maximize the **Macro F1-Score**. The search space focused on:
*   `n_estimators`: 50–300
*   `learning_rate`: 0.01–0.2 (log-scale)
*   `max_depth`: 3–12
*   `num_leaves`: 20–100

### Production Pipeline "Sealing"
The final artifact (`marine_engine_v2.pkl`) is a serialized Scikit-Learn **Pipeline** that encapsulates both the `StandardScaler` and the `LGBMClassifier`. We attached the `diagnosis_map` metadata directly to the object, enabling the `InferenceWorker` to remain agnostic of class indexing.

### Performance Profile
An audit on a 20% chronological holdout set revealed the following diagnostic strengths:
*   **Overall Accuracy**: 84%
*   **Macro F1-Score**: 0.79
*   **Top Performers**: The model achieves near-perfect detection (**F1 > 0.99**) for *Bearing/Vibration Faults* and *Mixed Faults*.
*   **Challenges**: *Fuel Injection Faults* (F1: 0.34) show the highest confusion, often overlapping with normal thermal fluctuations, suggesting a need for more specialized fluid-domain features in future iterations.

---

## Why Kafka? Why Redis?

### Apache Kafka — The Nervous System

Kafka is **not** used here as a simple message queue. It serves as the **durable, ordered, replayable event log** that decouples every service in the system.

| Requirement | Why Kafka Solves It |
|-------------|-------------------|
| **Decoupling** | The Simulator, ML Worker, and API are completely independent. Replace any one without touching the others. |
| **Durability** | Messages persist on disk. If the ML Worker crashes, no data is lost — it resumes from the last committed offset. |
| **Ordering** | Sensor readings arrive in strict chronological order within each partition. This is essential for time-series coherence. |
| **Fan-out** | Multiple consumers (ML Worker, future logging service, future alerting service) can independently read the same topic without interfering with each other. |
| **Backpressure** | If the ML Worker is slower than the Simulator, Kafka absorbs the burst. No data loss, no producer blocking. |
| **Replayability** | During development or debugging, you can re-consume historical messages from any offset — the event log is the source of truth. |

**Alternative considered:** Direct TCP/gRPC between services. Rejected because it creates tight coupling, requires service discovery, and offers no message persistence.

### Redis — The State Cache

Redis manages the **sliding window buffer** for the inference pipeline. Each incoming sensor reading is pushed to a Redis list capped at 15 samples.

| Requirement | Why Redis Solves It |
|-------------|-------------------|
| **Sub-millisecond access** | The ML Worker queries the buffer on every inference cycle (~1 Hz). Redis LPUSH/LTRIM/LINDEX operations execute in <1ms. |
| **Atomic windowing** | `LPUSH` + `LTRIM` guarantees the buffer never exceeds the window size, even under concurrent writes. |
| **Shared state** | If you scale to multiple ML Workers, they share the same buffer without file locking or database contention. |
| **Ephemeral by design** | The buffer is intentionally volatile. If Redis restarts, the buffer rebuilds organically from the next incoming messages. No migration, no recovery procedure. |
| **Future: Trend Analysis** | The 15-sample window enables moving averages, rate-of-change calculations, and anomaly smoothing without touching the hot path of inference. |

**Alternative considered:** In-process Python `deque`. Rejected because it doesn't survive process restarts, can't be shared across workers, and isn't observable externally.

### TimescaleDB — The Historical Memory

While Redis holds the *current* state, TimescaleDB (a PostgreSQL extension) serves as the **long-term analytical brain**. It stores every telemetry packet and every AI prediction for post-incident investigation and model retraining.

| Requirement | Why TimescaleDB Solves It |
|-------------|-------------------|
| **Hypertables** | Automatic partitioning by time. Queries for "last 24 hours" are lightning fast because they only scan the relevant time-chunks. |
| **Relational Power** | Joins telemetry data with prediction results using standard SQL, allowing for complex "Post-Mortem" analysis. |
| **Compression** | Over time, old data is compressed natively, reducing disk usage by up to 90% without losing queryability. |
| **Continuous Aggregates** | Automatically calculates hourly/daily averages and health trends in the background for high-performance dashboards. |

### The DB Writer Service

The `src/services/db_writer/writer.py` service acts as the **bridge** between the event stream and the database.

*   **Multi-Topic Ingestion**: It consumes from both `raw_telemetry` and `engine_diagnostics` concurrently.
*   **Schema Safety**: Uses SQLAlchemy ORM models to validate data types and structures before insertion.
*   **Auto-Initialization**: On startup, it automatically creates the necessary tables and converts them into **TimescaleDB Hypertables**.

---

## Tech Stack

| Layer | Technology | Purpose |
|-------|-----------|---------|
| **Sensor Simulation** | Python, Pandas, kafka-python | CSV replay at 1Hz with Pydantic validation |
| **Event Streaming** | Apache Kafka + Zookeeper (Confluent 7.5) | Durable message backbone |
| **State Management** | Redis 7 (Alpine) | Sliding window buffer |
| **ML Inference** | LightGBM, Scikit-learn, Joblib | Fault classification pipeline |
| **Time-Series DB** | TimescaleDB (PostgreSQL 15) | Historical telemetry storage |
| **API Gateway** | FastAPI, WebSockets | Real-time diagnostic delivery |
| **Frontend** | React, Vite, TailwindCSS, Recharts, Lucide | Live monitoring dashboard |
| **Infrastructure** | Docker, Docker Compose | Container orchestration |
| **Data Contracts** | Pydantic v2 | Schema validation (SSoT) |

---

## Project Structure

```
marine_engine_mlops/
│
├── docker/
│   └── docker-compose.infra.yml    # Kafka, Zookeeper, Redis, TimescaleDB
│
├── models/
│   └── marine_engine_v2.pkl        # Serialized LightGBM pipeline (~8MB)
│
├── notebook/                       # Jupyter notebooks (EDA, training)
│
├── src/
│   ├── core/
│   │   └── schemas.py              # Pydantic data contracts (SSoT)
│   │
│   ├── services/
│   │   ├── simulator/
│   │   │   ├── sensor_simulator.py # Kafka producer (CSV → raw_telemetry)
│   │   │   └── marine_engine_fault_dataset.csv  # 10,000 labeled readings
│   │   │
│   │   └── inference/
│   │       └── ml_worker.py        # Kafka consumer → Redis → LightGBM → Kafka producer
│   │
│   ├── api/
│   │   ├── routers/                # FastAPI route handlers
│   │   └── requirements.txt        # Python dependencies
│   │
│   └── db/
│       └── migrations/             # TimescaleDB schema migrations
│
├── frontend/                       # React + Vite dashboard
│
└── tests/                          # Test suite
```

---

## Quick Start

### Prerequisites

- **Docker** & **Docker Compose** installed
- **Python 3.12+**
- **Node.js 18+** (for frontend)

### 1. Start the Infrastructure

```bash
# Spin up Kafka, Zookeeper, Redis, and TimescaleDB
docker compose -f docker/docker-compose.infra.yml up -d
```

Verify all containers are healthy:

```bash
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
```

Expected output:

| Container | Status | Ports |
|-----------|--------|-------|
| `engine_kafka` | Up | `0.0.0.0:9092→9092/tcp` |
| `engine_zookeeper` | Up | `2181/tcp` |
| `engine_redis` | Up | `0.0.0.0:6379→6379/tcp` |
| `engine_timescaledb` | Up | `0.0.0.0:5432→5432/tcp` |

### 2. Install Python Dependencies

```bash
python -m venv .venv
source .venv/bin/activate

pip install kafka-python pandas pydantic redis joblib scikit-learn lightgbm numpy
```

### 3. Create Kafka Topics (Auto-created on first publish, but explicit is cleaner)

```bash
docker exec engine_kafka kafka-topics \
  --create --topic raw_telemetry \
  --bootstrap-server localhost:9092 \
  --partitions 1 --replication-factor 1

docker exec engine_kafka kafka-topics \
  --create --topic engine_diagnostics \
  --bootstrap-server localhost:9092 \
  --partitions 1 --replication-factor 1
```

---

## Running the Services

Open **three separate terminals** and run the services in this order:

### Terminal 1 — ML Inference Worker (start first, it waits for messages)

```bash
source .venv/bin/activate
python src/services/inference/ml_worker.py
```

Expected output:
```
Initializing ML Inference Worker...
Model loaded successfully from models/marine_engine_v2.pkl
Connected to Redis State Cache.
Kafka Pipeline established (Consumer + Producer).

Worker Active. Monitoring stream and broadcasting diagnostics...
```

### Terminal 2 — Sensor Simulator (start second, begins emitting at 1Hz)

```bash
source .venv/bin/activate
python src/services/simulator/sensor_simulator.py
```

Expected output:
```
Loading raw dataset from .../marine_engine_fault_dataset.csv...
Total rows to replay: 10000

--- RAW DATASET REPLAYER ACTIVE ---
Publishing to 'raw_telemetry' at 1Hz...
[2026-04-29T00:04:43] Emitted Row 0 | True CSV State: 0
[2026-04-29T00:04:44] Emitted Row 1 | True CSV State: 0
...
```

### Terminal 3 — Watch the ML Worker React

The ML Worker terminal will come alive with real-time diagnostics:

```
🟢 [2026-04-29T00:04:43] Normal Operation (97.1%) | Health: 97.1%
🔴 [2026-04-29T00:04:44] Turbocharger Failure (100.0%) | Health: 0.0%
🟢 [2026-04-29T00:04:45] Normal Operation (75.0%) | Health: 75.0%
🔴 [2026-04-29T00:04:46] Bearing/Vibration Fault (100.0%) | Health: 0.0%
```

---

