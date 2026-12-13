# Figures

This folder contains the main visual outputs of the **NYC Yellow Taxi Big Data Analytics** project.

Only the most relevant figures are included in order to keep the repository clear, lightweight, and easy to explore.

## Main Figures

The selected visuals illustrate the key stages and results of the project:

- Overall Big Data architecture
- Hadoop MapReduce vs Apache Spark benchmark
- Azure Event Hubs and Spark Structured Streaming validation
- H3 geospatial analysis
- Machine Learning actual vs predicted demand
- Machine Learning model comparison

## Files

```text
01_architecture_big_data.png
02_hadoop_vs_spark.png
03_streaming_event_hubs.png
04_geospatial_h3.png
05_ml_actual_vs_predicted.png
06_ml_model_comparison_rmse.png
```

## Figure Descriptions

### 01 — Big Data Architecture

Overview of the complete project architecture, from NYC Yellow Taxi data ingestion to the Bronze, Silver and Gold layers in Azure Databricks.

The architecture also includes data quality controls, Quarantine, Spark processing, Unity Catalog, Event Hubs streaming, H3 geospatial analysis, Machine Learning, and Databricks AI/BI reporting.

### 02 — Hadoop MapReduce vs Apache Spark

Comparison of execution times for the same hourly taxi-trip aggregation workload executed on the same virtual machine and using the same Silver dataset.

- Hadoop MapReduce: **37.784 s**
- Apache Spark: **14.919 s**
- Observed speedup: **approximately 2.53×**

This benchmark illustrates the execution-performance difference between the two processing paradigms in this experimental environment.

### 03 — Event Hubs and Structured Streaming

Validation of the streaming proof of concept using **Azure Event Hubs** and **Spark Structured Streaming**.

The experiment confirms:

- **50 incoming messages** in Azure Event Hubs
- **50 events processed and persisted**
- Event-time aggregation using **5-second windows**
- Window counts of **8 + 16 + 15 + 11 = 50 events**
- No server error observed during the validation

### 04 — H3 Geospatial Analysis

Geospatial analysis of NYC Taxi pickup demand using Taxi Zones and **H3 spatial indexing**.

The project validates the indexing of **263 official TLC Taxi Zones** into H3 cells and visualizes the spatial distribution of pickup demand across New York City.

The displayed map represents demand at Taxi Zone level using representative geographic points and should not be interpreted as individual taxi GPS trajectories.

### 05 — Actual vs Predicted Demand

Comparison between actual and predicted hourly taxi demand during the test period.

The final Machine Learning model reproduces the main daily demand cycles and follows the overall temporal evolution of real pickup demand.

### 06 — Model Comparison

Comparison of Machine Learning models using **test RMSE**.

The evaluated approaches include:

- Linear Regression
- Gradient-Boosted Trees (GBT)
- Random Forest
- Lag-24 baseline

Linear Regression achieves the lowest test RMSE among the evaluated approaches and was retained as the final operational model.

---

These figures provide a concise visual summary of the main technical implementations, experimental validations, and analytical results of the project.