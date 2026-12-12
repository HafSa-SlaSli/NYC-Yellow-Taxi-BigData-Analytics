# Data

This project uses the official **NYC TLC Yellow Taxi Trip Records — January 2024** dataset.

## Main dataset

- File: `yellow_tripdata_2024-01.parquet`
- Records: **2,964,624 trips**
- Original features: **19 columns**
- Format: Apache Parquet

The dataset includes information such as:

- Pickup and dropoff timestamps
- Pickup and dropoff Taxi Zone IDs
- Trip distance
- Passenger count
- Payment type
- Fare amount
- Tip amount
- Total amount

## Data source

The original dataset is publicly available from the **New York City Taxi & Limousine Commission (NYC TLC)**.

Official source:  
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

The Taxi Zone reference data used for geospatial analysis also comes from NYC TLC.

## Repository policy

The complete raw dataset is **not stored in this GitHub repository**.

Large files such as `.parquet`, `.csv`, `.geojson`, and shapefiles are excluded through `.gitignore`.

This keeps the repository lightweight and avoids duplicating publicly available datasets.

## Data pipeline

The project follows the following data flow:

```text
Raw NYC TLC Data
      ↓
Bronze
      ↓
Data Quality
      ↓
Silver + Quarantine
      ↓
Gold
      ↓
Analytics / Geospatial / Machine Learning / Dashboard
```

After data quality validation:

- Bronze: **2,964,624 records**
- Silver: **2,963,736 valid records**
- Quarantine: **888 invalid records**
- Preserved data: **99.97%**