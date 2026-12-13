# SQL Queries

This folder contains the original analytical SQL queries used in **Azure Databricks SQL** for the NYC Yellow Taxi Big Data Analytics project.

The queries operate on the Gold analytical tables generated during the project and support the final dashboard and business analysis.

## Files

### `01_Gold_KPI_Summary.sql`

Returns the main global KPI summary from the Gold KPI table.

Main indicators include:

- Total number of trips
- Total amount
- Average amount
- Average trip distance

---

### `02_Gold_Hourly_Analysis.sql`

Analyzes taxi demand by pickup hour.

The query returns:

- Pickup hour
- Total number of trips
- Average trip distance
- Average trip duration
- Average total amount

This query is used to analyze hourly demand patterns.

---

### `03_Gold_Borough_Analysis.sql`

Provides aggregated taxi-trip statistics by pickup borough.

The query returns:

- Pickup borough
- Total number of trips
- Average trip distance
- Average trip duration
- Average total amount
- Total amount

This analysis supports borough-level comparison in the final dashboard.

---

### `04_Gold_Top_Pickup_Zones.sql`

Identifies the most active pickup zones.

The query returns:

- Pickup borough
- Pickup zone
- Total number of trips
- Average trip distance
- Average trip duration
- Average total amount
- Total amount

The results are ordered by trip volume to identify the top pickup zones.

---

## Usage

These SQL queries were originally created and executed in **Databricks SQL Editor** using the Gold tables of the project.

They are included here to preserve the original analytical workflow and improve reproducibility.