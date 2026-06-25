# 🛒 E-commerce Order Processing Pipeline — Apache Airflow POC

A production-grade Apache Airflow proof-of-concept that simulates a real-world
**e-commerce order lifecycle** from order ingestion through shipping confirmation.

---

## ✨ Airflow Features Demonstrated

| Feature | Where |
|---|---|
| `FileSensor` | Watches `data/incoming/` for new order CSVs |
| `PythonOperator` | Validation, payment, inventory, fulfillment logic |
| `BranchPythonOperator` | Routes valid vs invalid orders; pass vs fail checks |
| `TaskGroup` | Groups payment + inventory + fraud checks |
| `XComs` | Passes data (file paths, counts, results) between tasks |
| `Retries + retry_delay` | Payment gateway simulation with 20% transient failures |
| `SLA monitoring` | Fulfillment SLA: 5 minutes |
| `TriggerDagRunOperator` | Triggers daily summary DAG after each order run |
| `on_failure_callback` | Notifies on any task failure |
| `Custom Hook` | `OrderDatabaseHook` for SQLite order state store |
| `Celery Executor` | Full distributed execution via Redis |

---

## 🗂 Project Structure

```
apache_airflow_poc/
├── docker-compose.yml          ← Full Airflow stack
├── .env                        ← Docker env vars
├── requirements.txt
├── README.md
│
├── dags/
│   ├── order_processing_dag.py ← MAIN pipeline DAG
│   ├── daily_summary_dag.py    ← Summary/reporting DAG
│   └── utils/
│       ├── validators.py       ← Field-level order validation
│       ├── fraud_detector.py   ← Rule-based fraud scoring
│       ├── notifier.py         ← Structured event notifications
│       └── db_helper.py        ← SQLite order state persistence
│
├── plugins/
│   └── hooks/
│       └── order_db_hook.py    ← Custom Airflow Hook
│
├── data/
│   ├── incoming/               ← Drop CSVs here (FileSensor watches)
│   ├── processed/              ← Validated + shipped order archives
│   ├── quarantine/             ← Invalid/rejected orders
│   └── reports/                ← JSON + CSV reports (read by dashboard)
│
├── scripts/
│   ├── generate_orders.py      ← Generate sample order CSVs
│   └── seed_db.py              ← Pre-populate DB with historical data
│
└── dashboard/
    ├── index.html              ← Live order dashboard
    ├── styles.css
    └── app.js
```

---

## 🚀 Quick Start

### Prerequisites
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running
- At least **4 GB RAM** allocated to Docker

### Step 1 — Start Airflow

```powershell
cd C:\Users\rawat\Desktop\apache_airflow_poc

# Start all services (first run takes ~3-5 minutes to pull images)
docker-compose up -d

# Watch initialization logs
docker-compose logs -f airflow-init
```

### Step 2 — Open Airflow UI

```
URL:      http://localhost:8080
Username: admin
Password: admin
```

You should see two DAGs:
- `order_processing_pipeline`
- `daily_order_summary`

### Step 3 — Generate Sample Orders

Open a new terminal:

```powershell
# Generate 20 normal orders
python scripts/generate_orders.py

# Generate 30 orders with bad data (triggers validation branching)
python scripts/generate_orders.py --count 30 --inject-bad

# Generate orders with fraud signals
python scripts/generate_orders.py --count 25 --inject-fraud

# Generate all types mixed
python scripts/generate_orders.py --count 50 --inject-bad --inject-fraud
```

The FileSensor picks up the CSV within **15 seconds** and triggers the pipeline.

### Step 4 — Watch the Pipeline Run

1. Go to Airflow UI → `order_processing_pipeline`
2. Click **▶ Trigger DAG** (or wait for the 5-min schedule)
3. Open **Graph View** to see tasks execute in real time
4. Watch the **TaskGroup `order_checks`** run payment, inventory, and fraud checks in parallel
5. See the **BranchPythonOperator** route to fulfillment or cancellation

### Step 5 — Run the Daily Summary

Either wait for `order_processing_pipeline` to finish (it auto-triggers the summary),
or manually trigger `daily_order_summary` in the Airflow UI.

This writes `data/reports/latest_summary.json` and `data/reports/latest_orders.csv`.

### Step 6 — Open the Dashboard

Simply open in your browser:
```
C:\Users\rawat\Desktop\apache_airflow_poc\dashboard\index.html
```

The dashboard auto-refreshes every **30 seconds** and reads from `data/reports/`.
If no data files exist yet, it shows a **demo mode** with sample data.

---

## 🔄 Pipeline Flow

```
[FileSensor: data/incoming/*.csv]
          │
    [init_db] → [find_order_file]
          │
    [validate_orders]
          │
  [branch_on_validation]
    /              \
[no_valid_orders]  [TaskGroup: order_checks]
                   ├─ check_payment   (retries=3, SLA 2min)
                   ├─ check_inventory (SLA 1min)
                   └─ detect_fraud    (SLA 2min)
                          │
                  [branch_on_checks]
                   /              \
           [fulfill_order]    [cancel_and_notify]
           (SLA: 5min)              │
                │              [archive_file]
           [ship_and_update]        │
                │         [trigger_daily_summary]
           [send_confirmation]
```

---

## 🧪 Testing Scenarios

| Scenario | Command |
|---|---|
| Normal orders (all pass) | `python scripts/generate_orders.py` |
| With validation failures | `--inject-bad` |
| With fraud detection | `--inject-fraud` |
| All mixed | `--inject-bad --inject-fraud` |
| High volume | `--count 100` |

---

## 📊 Dashboard Features

- **KPI Cards**: Total orders, revenue, shipped, fraud, cancelled, avg order value
- **Status Donut Chart**: Real-time order status breakdown
- **Category Bar Chart**: Orders by product
- **Pipeline Stage Health**: Visual count + progress bar per stage
- **Orders Table**: Filterable by status, shows fraud scores, shipment IDs
- **Notification Feed**: Live event stream from the pipeline

---

## 🛑 Shutdown

```powershell
docker-compose down          # Stop all containers
docker-compose down -v       # Stop and remove all volumes (full reset)
```

---

## 📁 Key Files

| File | Purpose |
|---|---|
| [`dags/order_processing_dag.py`](dags/order_processing_dag.py) | Main DAG — all pipeline logic |
| [`dags/daily_summary_dag.py`](dags/daily_summary_dag.py) | Summary/reporting DAG |
| [`dags/utils/validators.py`](dags/utils/validators.py) | Order validation rules |
| [`dags/utils/fraud_detector.py`](dags/utils/fraud_detector.py) | Fraud scoring engine |
| [`dags/utils/db_helper.py`](dags/utils/db_helper.py) | SQLite order state store |
| [`plugins/hooks/order_db_hook.py`](plugins/hooks/order_db_hook.py) | Custom Airflow Hook |
| [`scripts/generate_orders.py`](scripts/generate_orders.py) | Order CSV generator |
| [`dashboard/index.html`](dashboard/index.html) | Live dashboard |
