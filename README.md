# NYC Yellow Taxi Big Data Analytics

End-to-end Big Data analytics project based on the **NYC TLC Yellow Taxi dataset — January 2024**.

This project demonstrates how a large real-world mobility dataset can be transformed from raw data into reliable analytics, geospatial insights, machine learning predictions, and an interactive dashboard.

## Project Overview

The dataset contains:

- **2,964,624 taxi trips**
- **19 original features**
- Pickup and dropoff timestamps
- Trip distance
- Pickup and dropoff zones
- Passenger information
- Fare and payment information

The objective was to design and implement a complete Big Data pipeline using cloud and distributed computing technologies.

## Architecture

The project follows a **Medallion Architecture**:

**Raw Data → Bronze → Data Quality → Silver → Gold → Analytics & Dashboard**

Additional components were integrated for:

- Batch processing
- Distributed processing
- Real-time streaming
- Geospatial analytics
- Machine Learning
- Experiment tracking
- Data visualization
- Cloud cost optimization

## Data Quality

The raw dataset contains **2,964,624 records**.

After applying data quality rules:

- **2,963,736 records** were preserved in the Silver layer
- **888 technically invalid records** were placed in Quarantine
- **99.97% of the original dataset** was preserved

The Quarantine layer keeps rejected records with an explicit reason instead of silently deleting them.

## Hadoop MapReduce vs Apache Spark

The same hourly aggregation was executed with Hadoop MapReduce and Apache Spark on the same Azure virtual machine.

| Engine | Execution Time |
|---|---:|
| Hadoop MapReduce | 37.784 s |
| Apache Spark | 14.919 s |

In this experiment, **Spark was approximately 2.53× faster than MapReduce**.

This result is specific to the workload and infrastructure used in this project.

## Streaming Pipeline

A near-real-time streaming architecture was implemented using:

**Python Producer → Azure Event Hubs → Kafka API → Spark Structured Streaming → Delta Lake**

A demonstration stream of **50 events** was successfully processed:

- 50 events sent
- 50 events received
- 50 records persisted in Delta
- 0 server errors

Time-window aggregations were also tested using 5-second windows.

## Geospatial Analytics

The project uses official NYC Taxi Zones and **H3 spatial indexing**.

The analysis includes:

- Pickup demand by geographic zone
- Spatial demand distribution
- Origin–Destination flows
- H3 spatial indexing
- More than **25,000 origin–destination pairs**

The analysis is performed at the Taxi Zone level rather than using individual taxi GPS trajectories.

## Machine Learning

A demand forecasting pipeline was implemented with **Spark ML** and tracked using **MLflow**.

The objective is to predict the number of taxi pickups for a given zone and hour.

Final model:

**Linear Regression + business post-processing**

Final test metrics:

| Metric | Result |
|---|---:|
| RMSE | 10.2446 |
| MAE | 3.3509 |
| R² | 0.9559 |

Negative demand predictions were clipped to zero because negative taxi demand has no business meaning.

## Dashboard

The final results were published using **Databricks AI/BI Dashboard**.

The dashboard contains three main views:

1. **NYC Taxi Overview**
   - Total trips
   - Total amount
   - Average fare
   - Average distance
   - Hourly demand
   - Top pickup zones

2. **Geospatial Analytics**
   - Spatial demand distribution
   - Origin–Destination flows

3. **ML Demand Prediction**
   - Model performance
   - Model comparison
   - Actual vs predicted demand

## Key Business Results

Some important findings include:

- Approximately **2.96 million valid trips**
- Total transaction amount: approximately **$79.41 million**
- Average trip amount: **$26.80**
- Average trip distance: **3.65 miles**
- **Manhattan** dominates pickup activity
- **JFK Airport** is the most active pickup zone with **145,185 trips**
- Peak demand occurs around **6 PM**

## Technologies

- Microsoft Azure
- Azure Data Lake Storage Gen2
- Azure Databricks
- Apache Spark
- PySpark
- Spark SQL
- Delta Lake
- Unity Catalog
- Apache Hadoop
- HDFS
- YARN
- Hadoop MapReduce
- Azure Event Hubs
- Kafka API
- Spark Structured Streaming
- H3
- Spark ML
- MLflow
- Databricks AI/BI

## Repository Structure

```text
NYC-Yellow-Taxi-BigData-Analytics/
│
├── data/
│   └── Dataset documentation and samples
│
├── docs/
│   └── Project documentation and report
│
├── figures/
│   └── Architecture diagrams and project screenshots
│
├── notebooks/
│   └── Databricks / PySpark notebooks
│
├── sql/
│   └── Spark SQL analytical queries
│
├── src/
│   └── Python and streaming scripts
│
├── .gitignore
└── README.md
```

## FinOps

The project was developed using an **Azure for Students** subscription.

Cost-control practices included:

- Small compute resources
- Serverless compute when appropriate
- SQL Warehouse auto-stop
- VM automatic shutdown
- VM deallocation after experiments
- Event Hubs deletion after streaming validation

The documented Azure cost during the monitored period was approximately **$10.34**.

## Limitations

The current version of the project has several limitations:

- Analysis covers January 2024 only
- Streaming is a proof-of-concept using 50 replayed historical events
- Geospatial analysis is performed at Taxi Zone level
- The Hadoop/Spark benchmark was performed on a small single VM
- The Machine Learning model requires business post-processing for negative predictions

## Future Improvements

Possible extensions include:

- Analysis over several months
- Weather and event data integration
- Multi-resolution H3 analysis
- Permanent streaming architecture
- Additional Machine Learning models
- Multi-period model validation

## Authors

**Hafsa SLASLI** — Repository owner & code implementation  
**Imane BAHOUH** — Project collaborator

Master Intelligence Artificielle et Technologies Émergentes  
Faculté des Sciences Appliquées de Nador