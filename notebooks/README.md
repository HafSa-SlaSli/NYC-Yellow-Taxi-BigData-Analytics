# Notebooks

This folder contains the main Databricks / PySpark notebooks used in the NYC Yellow Taxi Big Data project.

The notebooks cover the complete processing pipeline from raw data ingestion to analytics, streaming, geospatial analysis, and Machine Learning.

## Planned notebook organization

```text
01_bronze_ingestion
02_data_quality_silver
03_gold_aggregations
04_spark_sql_analytics
05_structured_streaming
06_geospatial_h3
07_ml_demand_prediction
08_dashboard_validation
```

## Notebook descriptions

### 01 — Bronze Ingestion
Loads the raw NYC Yellow Taxi dataset and stores the data in the Bronze layer.

Main tasks:
- Read the Parquet dataset
- Inspect schema and data volume
- Validate the raw input
- Preserve the original data for traceability

### 02 — Data Quality & Silver
Applies data quality rules and creates the Silver and Quarantine layers.

Main tasks:
- Detect invalid timestamps
- Identify unusual values
- Apply hard-reject rules
- Preserve valid but atypical records using flags
- Validate row balance

Final result:
- Silver: 2,963,736 records
- Quarantine: 888 records

### 03 — Gold Aggregations
Creates analytical Gold tables used for reporting and dashboarding.

Main outputs:
- Global KPIs
- Hourly demand
- Borough-level aggregations
- Pickup-zone aggregations

### 04 — Spark SQL Analytics
Uses Spark SQL to query the Gold tables.

Main analyses:
- Global KPIs
- Hourly activity
- Borough distribution
- Top pickup zones

### 05 — Structured Streaming
Demonstrates a near-real-time streaming pipeline.

Architecture:

```text
Python Producer
      ↓
Azure Event Hubs
      ↓
Kafka API
      ↓
Spark Structured Streaming
      ↓
Delta Lake
```

The demonstration validates the processing of 50 replayed events.

### 06 — Geospatial Analysis with H3
Performs spatial analysis using official NYC Taxi Zones and H3 indexing.

Main tasks:
- Taxi Zone enrichment
- H3 spatial indexing
- Pickup demand distribution
- Origin–destination analysis

### 07 — Machine Learning Demand Prediction
Builds and evaluates demand forecasting models using Spark ML.

Objective:
Predict the number of taxi pickups for a given zone and hour.

The experiments are tracked using MLflow.

Final model:
- Linear Regression
- Business post-processing with negative predictions clipped to zero

Final metrics:
- RMSE: 10.2446
- MAE: 3.3509
- R²: 0.9559

### 08 — Dashboard Validation
Validates the final analytical outputs used in the Databricks AI/BI Dashboard.

The dashboard contains:
- NYC Taxi Overview
- Geospatial Analytics
- ML Demand Prediction

## Notes

The notebooks are exported from Azure Databricks and added to this repository for reproducibility and project documentation.

No credentials, connection strings, secrets, or private Azure configuration should be stored in these notebooks.