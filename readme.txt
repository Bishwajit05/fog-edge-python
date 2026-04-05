================================================================
  Fog and Edge Computing Project — H9FECC
  NCI MSc Cloud Computing | Semester 2, 2026
================================================================

STUDENT: Bishwajit
COURSE : MSc Cloud Computing (MSCCLOUD1)

OVERVIEW
--------
Three-layer IoT architecture using virtual sensors, a coded fog node,
and a scalable cloud backend — all implemented in Python.

  Layer 1 — Sensors   : 5 virtual sensor simulators
  Layer 2 — Fog Node  : Flask API with aggregation + anomaly detection
  Layer 3 — Backend   : Scalable Flask API + SQLite/DynamoDB + live dashboard

================================================================
  PREREQUISITES
================================================================
  - Python 3.10+ (https://www.python.org/)
  - pip (comes with Python)
  - (Optional) Docker + Docker Compose for containerised run
  - (Optional) AWS account + configured CLI for cloud deployment

================================================================
  INSTALLATION (Local — three terminal windows)
================================================================

1. Clone / unzip the project to a folder.

2. (Recommended) Create a virtual environment:

     python -m venv venv
     # Windows
     venv\Scripts\activate
     # macOS / Linux
     source venv/bin/activate

3. Install dependencies:

     pip install -r requirements.txt

================================================================
  RUNNING LOCALLY
================================================================

Open three separate terminal windows inside the project root.

--- Terminal 1: Start the Backend ---
     python backend/app.py

   The backend starts on http://localhost:5000
   Open http://localhost:5000 in your browser to see the dashboard.

--- Terminal 2: Start the Fog Node ---
     python fog_node/fog_app.py

   The fog node starts on http://localhost:5001

--- Terminal 3: Start the Sensors ---
     python sensors/sensor_manager.py

   All 5 sensors start generating and dispatching data.
   Watch the dashboard update in real-time.

================================================================
  CONFIGURATION
================================================================

All settings are in config/config.yaml

Sensor settings (per sensor):
  enabled       : true / false
  frequency     : seconds between sensor readings
  dispatch_rate : seconds between dispatches to fog node
  min_value / max_value     : simulated range
  anomaly_threshold         : value above which an alert fires

Fog Node:
  fog_node.host / .port     : binding address
  fog_node.dispatch.use_aws_sqs : set true to publish to SQS

Backend:
  backend.storage.type      : "sqlite" (local) or "dynamodb" (AWS)
  backend.queue.type        : "local" or "sqs"

================================================================
  RUNNING WITH DOCKER COMPOSE
================================================================

   docker-compose up --build

   This starts backend, fog_node, and sensors as separate containers.
   Dashboard: http://localhost:5000

================================================================
  AWS CLOUD DEPLOYMENT
================================================================

1. Deploy the CloudFormation stack:

     aws cloudformation deploy \
       --template-file aws/cloudformation.yaml \
       --stack-name fog-edge-stack \
       --capabilities CAPABILITY_IAM

2. Note the Outputs (SQS URL, DynamoDB table name).

3. Update config/config.yaml:
     aws.sqs_queue_url      : <SQS Queue URL from stack output>
     aws.dynamodb_table     : fog-edge-sensor-data-dev
     backend.storage.type   : dynamodb
     backend.queue.type     : sqs
     fog_node.dispatch.use_aws_sqs : true

4. Push Docker images to ECR and deploy tasks to ECS:
   (Use the ECS cluster created by CloudFormation)

================================================================
  API ENDPOINTS
================================================================

Fog Node (port 5001):
  POST /api/sensor   — receive raw readings from sensors
  GET  /api/health   — liveness probe
  GET  /api/stats    — fog node runtime statistics

Backend (port 5000):
  GET  /             — live dashboard (HTML)
  POST /api/ingest   — receive processed payloads from fog node
  GET  /api/data/latest        — last 50 payloads
  GET  /api/data/<sensor_type> — payloads by type
  GET  /api/stats    — per-type aggregate statistics
  GET  /api/stream   — Server-Sent Events for live dashboard
  GET  /api/health   — liveness probe

================================================================
  PROJECT STRUCTURE
================================================================

fog-edge-project/
├── config/
│   └── config.yaml              # all configuration
├── sensors/
│   ├── base_sensor.py           # abstract base sensor
│   ├── temperature_sensor.py    # sinusoidal temperature model
│   ├── humidity_sensor.py       # inverse-temperature model
│   ├── co2_sensor.py            # occupancy-driven drift model
│   ├── motion_sensor.py         # Markov-chain PIR model
│   ├── pressure_sensor.py       # random-walk barometric model
│   └── sensor_manager.py        # starts all sensors
├── fog_node/
│   ├── fog_app.py               # Flask API (ingest endpoint)
│   ├── processor.py             # aggregation + anomaly detection
│   └── dispatcher.py            # HTTP / SQS dispatch to backend
├── backend/
│   ├── app.py                   # Flask API + SSE + dashboard
│   ├── storage.py               # SQLite / DynamoDB abstraction
│   ├── queue_handler.py         # local queue / SQS consumer
│   ├── data/                    # SQLite database (auto-created)
│   └── templates/
│       └── dashboard.html       # real-time Chart.js dashboard
├── aws/
│   └── cloudformation.yaml      # SQS + DynamoDB + ECS stack
├── Dockerfile.backend
├── Dockerfile.fog
├── Dockerfile.sensors
├── docker-compose.yml
├── requirements.txt
└── readme.txt

================================================================
  SENSOR TYPES
================================================================

  temperature  — Sinusoidal diurnal cycle + Gaussian noise (°C)
  humidity     — Inverse-temperature correlation + noise (%RH)
  co2          — Occupancy-driven drift with ventilation events (ppm)
  motion       — 2-state Markov chain PIR simulation (0/1)
  pressure     — Slow random walk barometric model (hPa)

================================================================
  SCALABILITY DESIGN
================================================================

The backend is designed for scalability:
  - Ingest endpoint immediately enqueues (non-blocking)
  - QueueHandler background thread drains queue asynchronously
  - Swap config to SQS for AWS-native scalable queuing
  - DynamoDB scales on-demand with PAY_PER_REQUEST billing
  - ECS Fargate autoscales container instances on load
  - SSE stream enables real-time push without polling overhead

================================================================
