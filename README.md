# NYC Yellow Taxi Big Data Analytics

End-to-end Big Data analytics project based on **NYC Yellow Taxi January 2024 data**, implemented with Microsoft Azure, Azure Databricks, Apache Spark, Hadoop MapReduce, Delta Lake, Event Hubs, H3 and MLflow.

The project covers the complete lifecycle of a Big Data system: ingestion, storage, data quality, distributed processing, streaming, geospatial analytics, Machine Learning, visualization and FinOps.

---

## Project Overview

The objective of this project is to design and validate a complete Big Data pipeline capable of processing and analyzing millions of NYC Yellow Taxi trips.

The workflow includes:

- Cloud data ingestion and storage
- Medallion architecture: Bronze, Silver and Gold
- Data quality validation and Quarantine
- Distributed processing with Apache Spark
- Hadoop MapReduce vs Spark benchmarking
- Event-driven processing with Azure Event Hubs
- Spark Structured Streaming
- H3 geospatial analysis
- Taxi demand prediction with Spark ML
- Experiment tracking with MLflow
- Databricks AI/BI dashboards
- Cloud cost monitoring and FinOps practices

---

## Global Architecture

![NYC Yellow Taxi Big Data Architecture](figures/01_architecture_big_data.png)

The architecture is built around an Azure Databricks Lakehouse and follows a Medallion approach:

```text
NYC Yellow Taxi Data
        |
        v
Azure Data Lake Storage
        |
        v
      Bronze
        |
        v
Data Quality + Quarantine
        |
        v
      Silver
        |
        v
       Gold
        |
        +--------------------+
        |                    |
        v                    v
 Geospatial / H3      Machine Learning
        |                    |
        +---------+----------+
                  |
                  v
         Databricks AI/BI
```

A separate streaming proof of concept validates:

```text
Historical Taxi Events
        |
        v
Azure Event Hubs
        |
        v
Spark Structured Streaming
        |
        v
Delta Table + 5-second windows
```

---

## Dataset

The project uses the official **NYC TLC Yellow Taxi Trip Records – January 2024**.

### Initial Dataset

| Metric | Value |
|---|---:|
| Raw records | **2,964,624** |
| Columns | **19** |
| Format | Apache Parquet |
| Period | January 2024 |

The raw dataset is not stored in this repository because of its size.

---

## Medallion Architecture

### Bronze

The Bronze layer preserves the source data with minimal transformation.

Purpose:

- Raw-data traceability
- Reproducibility
- Initial cloud storage
- Recovery capability

### Data Quality and Quarantine

Quality rules separate technically valid rows from invalid records.

| Layer | Records |
|---|---:|
| Bronze | **2,964,624** |
| Silver | **2,963,736** |
| Quarantine | **888** |
| Preserved data | **≈ 99.97%** |

The Quarantine layer keeps invalid records instead of silently deleting them.

### Silver

The Silver layer contains cleaned and standardized data ready for analytical processing.

### Gold

Gold tables provide business-oriented aggregations used by:

- Spark SQL
- Geospatial analysis
- Machine Learning
- Databricks AI/BI dashboards

---

## Hadoop MapReduce vs Apache Spark

The same hourly aggregation workload was executed using Hadoop MapReduce and Apache Spark on the same experimental VM environment and Silver dataset.

![Hadoop vs Spark Benchmark](figures/02_hadoop_vs_spark.png)

| Framework | Real execution time |
|---|---:|
| Hadoop MapReduce | **37.784 s** |
| Apache Spark | **14.919 s** |

Observed speedup:

**Spark ≈ 2.53× faster than Hadoop MapReduce in this experiment.**

This result is specific to the tested workload and single-VM experimental environment and should not be interpreted as a universal benchmark.

---

## Streaming with Azure Event Hubs

A streaming proof of concept was implemented using:

**Azure Event Hubs → Spark Structured Streaming → Delta Lake**

![Streaming Validation](figures/03_streaming_event_hubs.png)

Validation results:

- **50 historical taxi events** replayed
- **50 incoming messages** observed in Event Hubs
- **50 events** processed by Spark Structured Streaming
- Event-time processing
- **5-second windows**
- Window distribution: **8 + 16 + 15 + 11 = 50**
- No server error observed during validation

The experiment validates the streaming architecture; it is not intended as a production-scale throughput benchmark.

---

## Geospatial Analysis with H3

Official TLC Taxi Zones were prepared and spatially indexed using **H3**.

![H3 Geospatial Analysis](figures/04_geospatial_h3.png)

Key results:

- **263 Taxi Zones**
- H3 spatial indexing
- Borough and Taxi Zone enrichment
- Pickup-demand analysis
- Origin–destination analysis
- Spatial demand visualization

The map represents demand at Taxi Zone level using representative geographic points. It does not represent individual taxi GPS trajectories.

---

## Machine Learning — Demand Prediction

The Machine Learning objective is to predict the:

**number of taxi pickups per zone and per hour.**

### Feature Engineering

The main features include:

- `lag_1`
- `lag_24`
- `lag_168`
- `rolling_mean_24`
- Weekend indicator
- Cyclical time features
- Taxi Zone encoding

Temporal features are constructed using past observations only to reduce data leakage risk.

### Temporal Split

The dataset is split chronologically instead of randomly:

| Split | Period / Size |
|---|---|
| Train | Before January 25 — **107,304 rows** |
| Validation | January 25–27 — **18,936 rows** |
| Test | January 28–31 — **25,248 rows** |

---

## Model Comparison

The following approaches were evaluated:

- Lag-24 baseline
- Linear Regression
- Random Forest
- Gradient-Boosted Trees (GBT)

![Model Comparison](figures/06_ml_model_comparison_rmse.png)

### Raw Test Performance

| Model | RMSE ↓ | MAE ↓ | R² ↑ |
|---|---:|---:|---:|
| Linear Regression | **10.2651** | 3.6380 | **0.9558** |
| GBT | 10.4834 | **3.0997** | 0.9539 |
| Random Forest | 11.6051 | 3.1913 | 0.9435 |
| Lag-24 baseline | 22.3138 | 5.3926 | 0.7910 |

Linear Regression was retained because it achieved the best test RMSE and R² among the evaluated approaches.

---

## Final Prediction Model

Linear Regression initially generated negative demand predictions, which are not meaningful for the business problem.

A non-negative post-processing rule was therefore applied:

```python
prediction_nonnegative = max(prediction, 0)
```

Final metrics after clipping:

| Metric | Final value |
|---|---:|
| RMSE | **10.2446** |
| MAE | **3.3509** |
| R² | **0.9559** |
| Negative final predictions | **0** |

![Actual vs Predicted Demand](figures/05_ml_actual_vs_predicted.png)

The predicted demand follows the main daily patterns observed in the real hourly demand.

---

## MLflow Experiment Tracking

ML experiments were tracked with **MLflow**.

Tracked runs include:

- `Baseline_Lag24`
- `Linear_Regression`
- `Random_Forest`
- `GBT`

The experiment stores model metrics and relevant parameters to improve reproducibility and traceability.

---

## Databricks AI/BI Dashboard

The final analytical dashboard contains three complementary pages.

### NYC Taxi Overview

Business KPIs including:

- Total trips
- Total amount
- Average amount
- Average trip distance
- Hourly demand
- Borough distribution
- Top pickup zones

### Geospatial Analytics

- Pickup-demand map
- Borough distribution
- Main origin–destination flows

### ML Demand Prediction

- Model-performance metrics
- Model comparison
- Actual vs predicted hourly demand

---

## Key Results

| Area | Result |
|---|---|
| Raw dataset | **2,964,624 trips** |
| Silver dataset | **2,963,736 valid records** |
| Quarantine | **888 records** |
| Data preserved | **≈ 99.97%** |
| Spark vs MapReduce | **≈ 2.53× faster in the tested workload** |
| Streaming validation | **50 / 50 events processed** |
| Taxi Zones indexed | **263** |
| Final ML RMSE | **10.2446** |
| Final ML MAE | **3.3509** |
| Final ML R² | **0.9559** |

---

## Technology Stack

### Cloud

- Microsoft Azure
- Azure Data Lake Storage Gen2
- Azure Databricks
- Azure Event Hubs

### Big Data

- Apache Spark
- Spark SQL
- Spark Structured Streaming
- Apache Hadoop
- HDFS
- YARN
- MapReduce
- Delta Lake

### Data Governance

- Unity Catalog

### Geospatial

- H3
- GeoPandas
- Shapely
- NYC TLC Taxi Zones

### Machine Learning

- Spark ML
- Linear Regression
- Random Forest
- Gradient-Boosted Trees
- MLflow

### Languages

- Python
- PySpark
- SQL

---

## Repository Structure

```text
NYC-Yellow-Taxi-BigData-Analytics/
│
├── data/
│   └── README.md
│
├── docs/
│   └── NYC_Yellow_Taxi_BigData_Report.pdf
│
├── figures/
│   ├── 01_architecture_big_data.png
│   ├── 02_hadoop_vs_spark.png
│   ├── 03_streaming_event_hubs.png
│   ├── 04_geospatial_h3.png
│   ├── 05_ml_actual_vs_predicted.png
│   ├── 06_ml_model_comparison_rmse.png
│   └── README.md
│
├── notebooks/
│   ├── 01_bronze_to_silver.ipynb
│   ├── 05_EventHubs_Structured_Streaming.ipynb
│   ├── 06_Geospatial_H3_Analysis.ipynb
│   ├── 07_ML_Demand_Prediction_MLflow.ipynb
│   └── README.md
│
├── sql/
│   ├── 01_Gold_KPI_Summary.sql
│   ├── 02_Gold_Hourly_Analysis.sql
│   ├── 03_Gold_Borough_Analysis.sql
│   ├── 04_Gold_Top_Pickup_Zones.sql
│   └── README.md
│
├── src/
│   └── README.md
│
├── .gitignore
├── .gitattributes
└── README.md
```

---

## Documentation

The complete technical report is available here:

**[NYC Yellow Taxi Big Data Project Report](docs/NYC_Yellow_Taxi_BigData_Report.pdf)**

Additional visual documentation is available in:

**[Project Figures](figures/)**

Databricks notebooks are available in:

**[Notebooks](notebooks/)**

Analytical SQL queries are available in:

**[SQL Queries](sql/)**

---

## FinOps

The project was developed under Azure for Students constraints.

Cost-control measures included:

- Serverless or limited compute when possible
- SQL Warehouse auto-stop
- Explicit SQL Warehouse shutdown
- Small Hadoop/Spark VM
- VM auto-shutdown
- VM deallocation after benchmarking
- Limited Event Hubs capacity
- Event Hubs resource deletion after validation

Azure Cost Management was used to monitor resource consumption. Subscription-level cost values are treated as FinOps context and are not presented as the exact project cost unless filtered exclusively to project resources.

---

## Limitations

The current implementation has several limitations:

- The main analysis covers **January 2024 only**
- Streaming is a proof of concept using **50 replayed historical events**
- Geospatial analysis operates at **Taxi Zone level**
- H3 indexing uses representative points rather than complete polygon coverage
- Hadoop/Spark benchmarking was performed on a **small single VM**
- The final Linear Regression model requires non-negative post-processing

---

## Future Improvements

Possible extensions include:

- Analysis over several months
- Weather and external-event integration
- Multi-resolution H3 analysis
- Permanent streaming architecture
- Additional Machine Learning models
- Multi-period model validation
- More advanced forecasting approaches
- Deployment of predictive services

---

## Authors

**Hafssa SLASLI**  
Repository owner & code implementation

**Imane BAHOUH**  
Project collaborator

**Master Intelligence Artificielle et Technologies Émergentes**  
Faculté des Sciences Appliquées de Nador