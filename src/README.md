# Source Code

The main executable code for this project is currently organized as **Databricks notebooks** and is available in the [`notebooks/`](../notebooks/) directory.

This `src/` directory is reserved for reusable Python or PySpark modules that may be extracted from the notebooks in future versions of the project.

## Current implementation

The main processing logic is implemented in:

- `01_bronze_to_silver.ipynb` — ingestion, data quality, Quarantine and Silver layer
- `05_EventHubs_Structured_Streaming.ipynb` — Azure Event Hubs and Spark Structured Streaming
- `06_Geospatial_H3_Analysis.ipynb` — Taxi Zones and H3 geospatial analysis
- `07_ML_Demand_Prediction_MLflow.ipynb` — demand prediction and MLflow experiment tracking

Keeping the original Databricks notebooks preserves the complete experimental workflow, outputs and validation steps.