# SkyPulse: End-to-End Flight Delay Lakehouse & Live Delay-Risk Prediction Platform using AWS

An end-to-end **AWS data engineering, analytics, and machine learning platform** that transforms US commercial flight data (2019–2023) through a **Bronze → Silver → Gold medallion lakehouse** using **AWS Glue (PySpark)**, catalogs partitioned Snappy-Parquet datasets via **AWS Glue Data Catalog & Crawlers**, forecasts airline-month delay risk with **XGBoost**, serves **live interactive predictions on Amazon EC2** via **FastAPI**, and delivers operational insights across a **two-page Power BI dashboard**.

## Project Summary

This repository implements a scalable cloud pipeline in `s3://elt-781504636344-ap-southeast-2-an/` (`ap-southeast-2`). Rather than relying on manual SQL transformations, it uses two automated **AWS Glue PySpark ETL jobs** (`flight-silver-etl` and `flight-gold-etl`) with explicit schema enforcement, automated data-quality checks, and cached multi-table aggregations. Downstream, a time-aware **XGBoost** classifier trained in **Amazon SageMaker AI (JupyterLab)** predicts high-delay months without temporal data leakage. The trained model is deployed on an **Amazon EC2 instance** with a **FastAPI** backend and web UI so users can run real-time delay-risk predictions directly from the browser, alongside **Amazon Athena** and **Power BI** for historical analytics.

**Key Highlights:**

- **Schema-Enforced Bronze → Silver ETL**: Uses an explicit 31-column `StructType` (resolving an upstream missing `AIRLINE_DOT` column shift), validates dates (`yyyy-MM-dd`) and binary status flags (`CANCELLED`, `DIVERTED`), removes exact duplicates, and outputs Snappy-compressed Parquet partitioned by `Year` and `Month`.

- **Efficient Silver → Gold Aggregations**: Reads and caches the Silver dataset once to build three analytics-ready Gold tables (`airline_summary`, `airport_summary`, and `route_monthly_summary`).

- **Cataloging & SQL Reconciliation**: Manages schemas and partition discovery with the **AWS Glue Data Catalog** (`flight_gold_db`) and **AWS Glue Crawlers**, paired with **Amazon Athena** reconciliation and analytics queries.

- **Leakage-Free ML Forecasting**: Chronologically splits data (2019–2022 train, 2023 test) using strictly lagged _previous-month_ features to predict high-delay airline months (**0.8426 ROC-AUC**, **0.9065 F1**).

- **Live Prediction Web App on EC2**: Serves the serialized XGBoost model (`model/flight_delay_xgboost_model.joblib`) via **FastAPI** (`be/app.py`) and an interactive frontend (`fe/`), packaged in `deployment.zip` for quick EC2 deployment so users can submit inputs and get instant delay-risk predictions.

- **Two-Page Power BI Dashboard**: Connects to the Gold layer via ODBC for executive delay tracking and airport/route network diagnostics.

## Architecture

![SkyPulse AWS Architecture Diagram](docs/architecture-diagram.png)

```text
  [Raw Flight CSV & Local Profiling Scripts (scripts/)]
                           │
                           ▼
  S3 Bronze (s3://elt-781504636344-ap-southeast-2-an/bronze/flight_data.csv)
                           │
                           ▼  AWS Glue ETL: flight-silver-etl (aws glue/bronze_to_silver_etl_job.py)
  S3 Silver (s3://.../silver/ · Parquet · Snappy · partitioned by Year/Month)
        ├──► AWS Glue Crawlers ──► AWS Glue Data Catalog (flight_gold_db)
        │                                       │
        ▼  AWS Glue ETL: flight-gold-etl ◄──────┴──► Amazon Athena (analytics & reconciliation SQL)
  S3 Gold (Parquet · Snappy · partitioned by Year/Month)
        ├──► airline_summary (933 rows) ──► ml/delay-pred.ipynb (XGBoost) ──► model/*.joblib
        │                                                                           │
        │                                                                           ▼
        │                                           Amazon EC2: FastAPI (be/app.py) + Web UI (fe/)
        │                                           [Live Delay-Risk Predictions via deployment.zip]
        ├──► airport_summary (ORIGIN + DESTINATION union) ──┐
        └──► route_monthly_summary (ORIGIN × DEST) ─────────┴──► Power BI (analytics/pbi_dashboard.pbix, 2 pages)
```

**AWS & Tech Stack:**

- **Storage**: Amazon S3 (`bronze/`, `silver/`, and `gold/` layers in `ap-southeast-2`).

- **ETL & Compute**: AWS Glue PySpark jobs (`flight-silver-etl`, `flight-gold-etl`) using `SparkSession` and `GlueContext`.

- **Metadata & Cataloging**: AWS Glue Data Catalog (`flight_gold_db`) and AWS Glue Crawlers for schema management and partition discovery.

- **SQL & Validation**: Amazon Athena (`athena/gold_analytics_queries.sql`, `athena/gold_etl_validation_reconciliation.sql`).

- **Machine Learning**: Amazon SageMaker AI (JupyterLab), scikit-learn `Pipeline`, `XGBClassifier`, serialized with `joblib`.

- **Live Inference & Web App**: Amazon EC2 running FastAPI (`be/app.py`) + static HTML/CSS/JS frontend (`fe/`), bundled in `deployment.zip`.

- **Business Intelligence**: Power BI (`analytics/pbi_dashboard.pbix` connected via ODBC).

## Data Pipeline Details

### 1. Bronze → Silver (`flight-silver-etl`)

Script: `aws glue/bronze_to_silver_etl_job.py`

- **Source**: `s3://elt-781504636344-ap-southeast-2-an/bronze/flight_data.csv`

- **Explicit Positional Schema**: Enforces a 31-field `StructType` (`FL_DATE` through `DELAY_DUE_LATE_AIRCRAFT`) with `spark.sql.ansi.enabled=false` and `spark.sql.shuffle.partitions=8`. Removing the phantom `AIRLINE_DOT` column prevents positional CSV column shifting that previously corrupted `FL_NUMBER` and `CANCELLED`.

- **Data Cleaning & Validation Gates**:
  - Trims whitespace and converts blank strings to `null` across 7 text columns.

- Parses `FL_DATE` using `yyyy-MM-dd` and fails fast with sample bad values if nulls appear.

- Enforces non-null binary values (`0`/`1`) on `CANCELLED` and `DIVERTED`, and logs `CANCELLATION_CODE` inconsistencies.

- Drops exact duplicate rows and logs counts before/after deduplication.

- Derives and validates `Year` (2019–2023) and `Month` (1–12), then logs yearly/monthly distributions.

- **Output**: Snappy-compressed Parquet partitioned by `Year` and `Month` at `s3://elt-781504636344-ap-southeast-2-an/silver/`.

### 2. AWS Glue Data Catalog, Crawlers & Athena Reconciliation

- **Glue Data Catalog**: Maintains centralized table schemas for the Gold layer in `flight_gold_db`, enabling consistent querying from Athena and Power BI.

- **Glue Crawlers**: Automatically scan S3 output prefixes after ETL runs to register new or updated `Year`/`Month` partitions and keep table metadata in sync.

- **Athena Validation**: Uses `athena/gold_etl_validation_reconciliation.sql` to verify Gold outputs against Silver counts and `athena/gold_analytics_queries.sql` for exploratory reporting.

### 3. Silver → Gold (`flight-gold-etl`)

Script: `aws glue/silver_to_gold_etl_job.py`

- Reads the Silver Parquet dataset once, verifies all 33 required columns via metadata, and caches the DataFrame in memory (`silver_df.cache()`) so all aggregations share a single scan before unpersisting.

- Writes three Snappy-compressed Parquet tables partitioned by `Year` and `Month`:

| Gold Table              | S3 Prefix                         | Grain                                   | Key Metrics                                                                                                                                                                            |
| :---------------------- | :-------------------------------- | :-------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `airline_summary`       | `.../gold/airline_summary/`       | `AIRLINE × Year × Month`                | Total flights, delayed/cancelled/diverted counts, delay & cancellation rates, avg delays, and totals for all 5 delay causes (`CARRIER`, `WEATHER`, `NAS`, `SECURITY`, `LATE_AIRCRAFT`) |
| `airport_summary`       | `.../gold/airport_summary/`       | `AIRPORT × AIRPORT_ROLE × Year × Month` | Separate `ORIGIN` and `DESTINATION` aggregations combined with `unionByName` (avoiding joins/Cartesian expansion)                                                                      |
| `route_monthly_summary` | `.../gold/route_monthly_summary/` | `ORIGIN × DEST × Year × Month`          | Departure/arrival delay counts & rates, cancellations, diversions, avg delays, and total/average `DISTANCE`                                                                            |

## Machine Learning Pipeline (`ml/delay-pred.ipynb`)

- **Objective**: Predict whether an airline will experience a **high-delay month** (`HIGH_DELAY_MONTH = 1` when `ARRIVAL_DELAY_RATE > 0.28`; 66.45% positive / 33.55% negative overall).

- **Data Source**: `airline_summary` (933 airline-month rows; 915 rows remaining after creating lag features).

- **Leakage-Free Features**: `AIRLINE`, `MONTH_CATEGORY`, and strictly previous-month (`.shift(1)`) airline metrics: `PREV_ARRIVAL_DELAY_RATE`, `PREV_AVG_ARR_DELAY`, `PREV_TOTAL_FLIGHTS`, and `PREV_CANCELLATION_RATE`.

- **Chronological Split**: Trained on **2019–2022** (795 rows) and evaluated on the unseen **2023** holdout (120 rows).

- **Model Pipeline**: `ColumnTransformer` (median imputation for numeric lags; most-frequent imputation + `OneHotEncoder(handle_unknown="ignore")` for categoricals) → `XGBClassifier` (`n_estimators=300`, `max_depth=4`, `learning_rate=0.05`, `subsample=0.8`, `colsample_bytree=0.8`, `scale_pos_weight=0.603`, `random_state=42`).

| Metric        | 2023 Holdout Score |
| :------------ | :----------------- |
| **Accuracy**  | `0.8333`           |
| **Precision** | `0.9151`           |
| **Recall**    | `0.8981`           |
| **F1 Score**  | `0.9065`           |
| **ROC-AUC**   | `0.8426`           |

## Live Predictions on Amazon EC2 (`be/app.py` + `fe/`)

The project includes a live prediction web application deployed on **Amazon EC2** using the bundled `deployment.zip` (`app.py`, `index.html`, `script.js`, `style.css`, and `flight_delay_xgboost_model.joblib`).

- **Backend (`be/app.py`)**: A **FastAPI** server that loads the trained XGBoost pipeline (`model/flight_delay_xgboost_model.joblib`), accepts airline, target month, and previous-month operational metrics via HTTP, and returns real-time delay-risk predictions and probabilities.
- **Frontend (`fe/`)**: A clean HTML/CSS/JS web interface (`fe/templates/index.html`, `fe/static/script.js`, `fe/static/style.css`) where users can interactively enter inputs and view live model predictions directly in the browser.
- **EC2 Deployment Flow**:
  1. Upload and unzip `deployment.zip` on the EC2 instance (with the appropriate inbound port opened in the Security Group).
  2. Install dependencies from `requirements.txt`.
  3. Start the FastAPI server with Uvicorn (e.g., `uvicorn app:app --host 0.0.0.0 --port 8000`).
  4. Open `http://<EC2-PUBLIC-IP>:8000` in your browser to run live flight delay-risk predictions.

## Power BI Dashboard (`analytics/pbi_dashboard.pbix`)

A two-page Power BI report connected via **ODBC**. Place both exported screenshots inside the `docs/` folder using the filenames below so they render automatically in this README:

### Page 1: Executive & Airline Delay Overview

![Power BI Dashboard - Page 1: Executive & Airline Delay Overview](docs/pbi-page-1-overview.png)

### Page 2: Airport & Route Network Analysis

![Power BI Dashboard - Page 2: Airport & Route Network Analysis](docs/pbi-page-2-network.png)

## Repository Structure

```text
├── aws glue/
│   ├── bronze_to_silver_etl_job.py
│   └── silver_to_gold_etl_job.py
├── athena/
│   ├── gold_analytics_queries.sql
│   └── gold_etl_validation_reconciliation.sql
├── ml/
│   └── delay-pred.ipynb
├── model/
│   └── flight_delay_xgboost_model.joblib
├── analytics/
│   └── pbi_dashboard.pbix
├── be/
│   └── app.py
├── fe/
│   ├── templates/index.html
│   └── static/{script.js,style.css}
├── scripts/
│   ├── Inspect_fl_date.py
│   ├── clean_dataset.py
│   ├── common_dates_check.py
│   ├── inspect_cancelled.py
│   └── profile_for_glue.py
├── dataset/
│   ├── dictionary.html
│   └── flight_data.csv
├── output/
│   ├── data_quality_report.csv
│   └── flight_data.csv
├── docs/
│   ├── architecture-diagram.png
│   ├── pbi-page-1-overview.png
│   └── pbi-page-2-network.png
├── deployment.zip
├── requirements.txt
└── README.md
```

## How to Run the Pipeline

1. **Stage Raw Data**: Upload `flight_data.csv` to `s3://elt-781504636344-ap-southeast-2-an/bronze/flight_data.csv`.
2. **Run Silver ETL**: Execute the `flight-silver-etl` AWS Glue job and confirm all data-quality checks pass in the job logs.
3. **Update Glue Data Catalog**: Run AWS Glue Crawlers against the `silver/` and `gold/` S3 prefixes to sync schemas and `Year`/`Month` partitions (`flight_gold_db`).
4. **Run Gold ETL**: Execute the `flight-gold-etl` AWS Glue job to materialize the three Gold Parquet tables.
5. **Reconcile & Analyze**: Run the SQL scripts in `athena/gold_etl_validation_reconciliation.sql` and `athena/gold_analytics_queries.sql`.
6. **Train ML, Deploy to EC2 & Refresh BI**: Run `ml/delay-pred.ipynb` in SageMaker AI, deploy `deployment.zip` to EC2 to serve live predictions via FastAPI, and refresh both Power BI dashboard pages.

## Troubleshooting

| Issue                                       | Cause                                                              | Solution                                                                                    |
| :------------------------------------------ | :----------------------------------------------------------------- | :------------------------------------------------------------------------------------------ |
| Column shift / `CANCELLED` validation error | Bronze CSV columns do not match the positional `StructType` schema | Verify exact column count and order (e.g., `AIRLINE_DOT` was dropped upstream)              |
| `ValueError` on `FL_DATE` or `Year`         | Unparseable date format or year outside 2019–2023                  | Inspect the sample invalid raw values printed in the Glue job logs                          |
| Stale or missing Athena partitions          | Overwritten S3 partitions not yet indexed in the Catalog           | Re-run the AWS Glue Crawler or execute `MSCK REPAIR TABLE`                                  |
| Memory pressure during Gold ETL             | Cached DataFrame or heavy shuffle across partitions                | Ensure `silver_df.unpersist()` runs after writes and tune Glue DPU allocation               |
| Cannot reach EC2 prediction web app         | EC2 Security Group blocking traffic or server bound to localhost   | Open the app port in EC2 Security Group inbound rules and run Uvicorn with `--host 0.0.0.0` |

## Security & Future Enhancements

- **Credential Hygiene**: Keep sensitive files (`flight-delay-key.pem`, `secrets.txt`) excluded from version control via `.gitignore`, and rotate any credentials that may have been exposed.
- **Next Steps**:
  - Define S3 buckets, IAM roles, Glue jobs, Crawlers, and EC2 resources using Infrastructure as Code (Terraform/CDK).
  - Parameterize S3 paths as Glue job arguments for easier environment promotion.
  - Add automated CI/CD checks for PySpark ETL scripts, FastAPI deployment, and model retraining workflows.
