# Apache Airflow — Teaching Course

A structured, classroom-ready repository covering Apache Airflow from the ground up.  
All examples target **Airflow 3.3.0** running on Docker + WSL or GitHub Codespaces.

---

## Course Outline

| # | File | What You Will Learn |
|---|------|---------------------|
| 1 | [Introduction to Airflow](./01_introduction_to_airflow.md) | What Airflow is, why it exists, evolution from cron |
| 2 | [Airflow Architecture](./02_airflow_architecture.md) | Core components, how they interact, execution model |
| 3 | [Setup Guide (Docker + WSL)](./03_setup_guide.md) | Installing and running Airflow locally on Windows |
| 4 | [Airflow 2.0 vs Airflow 3.0](./04_airflow2_vs_airflow3.md) | Key differences, breaking changes, what's new |
| 5 | [Sample ETL Pipeline DAG](./dags/sample_etl_pipeline.py) | A real-world 3-task ETL DAG to explore in the UI |

---

## Quick Start — Choose Your Setup

### Option 1 — WSL + Docker Desktop (recommended for Windows)

Best for a persistent local environment that mirrors a production deployment.

1. Make sure **Docker Desktop** and **WSL 2 with Ubuntu** are installed.
2. Follow the full [Setup Guide](./03_setup_guide.md).
3. Copy the DAG and open the UI:

```bash
cp dags/sample_etl_pipeline.py ~/airflow-docker/dags/
```

Go to `http://localhost:8080` — username `airflow`, password `airflow`.  
Trigger the DAG named **`ecommerce_daily_order_summary`**.

---

### Option 2 — GitHub Codespaces (zero local setup)

Best for quick exploration or when you cannot install Docker locally. Airflow runs
directly inside the Codespace using the built-in `airflow standalone` command.

#### Step 1 — Open a Codespace

Click **Code → Codespaces → Create codespace on main** in this repository.

#### Step 2 — Install Airflow

In the Codespace terminal:

```bash
pip install "apache-airflow==3.3.0"
```

> If you hit dependency conflicts, add the official constraint file:
> ```bash
> pip install "apache-airflow==3.3.0" \
>     --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.0/constraints-3.12.txt"
> ```

#### Step 3 — Set up the Airflow home directory

```bash
export AIRFLOW_HOME=$(pwd)/airflow-home
mkdir -p $AIRFLOW_HOME/dags
cp dags/sample_etl_pipeline.py $AIRFLOW_HOME/dags/
```

#### Step 4 — Start Airflow

```bash
airflow standalone
```

Airflow prints a one-time admin password to the terminal — copy it.

#### Step 5 — Open the UI

Codespaces automatically forwards port **8080**. Click the **Ports** tab in VS Code
and open the forwarded URL, or use the pop-up notification.

- **Username:** `admin`
- **Password:** shown in the terminal output from `airflow standalone`

Trigger the DAG named **`ecommerce_daily_order_summary`** and watch it run.

#### Stop Airflow

Press `Ctrl + C` in the terminal.

---

## Repository Structure

```
airflow-teaching-course/
├── README.md                        ← You are here (course index)
├── 01_introduction_to_airflow.md   ← What is Airflow & why it matters
├── 02_airflow_architecture.md      ← Architecture deep-dive
├── 03_setup_guide.md               ← Installation on Docker + WSL
├── 04_airflow2_vs_airflow3.md      ← Version comparison
└── dags/
    └── sample_etl_pipeline.py      ← Runnable e-commerce ETL example
```

---

> **License:** Provided for educational purposes.
