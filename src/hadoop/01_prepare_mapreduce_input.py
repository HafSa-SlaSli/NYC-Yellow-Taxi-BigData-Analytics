from pathlib import Path
from datetime import datetime
import csv
import os

import pyarrow.parquet as pq


# ============================================================
# CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_PARQUET = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "yellow_tripdata_2024-01.parquet"
)

OUTPUT_DIR = (
    PROJECT_ROOT
    / "data"
    / "hadoop"
)

OUTPUT_CSV = (
    OUTPUT_DIR
    / "yellow_taxi_2024-01_mapreduce.csv"
)

BATCH_SIZE = 100_000

JAN_START = datetime(2024, 1, 1, 0, 0, 0)
FEB_START = datetime(2024, 2, 1, 0, 0, 0)


# ============================================================
# CHECKS
# ============================================================

print("=" * 80)
print("PREPARE HADOOP / MAPREDUCE INPUT")
print("=" * 80)

if not INPUT_PARQUET.exists():
    raise FileNotFoundError(
        f"Input Parquet not found: {INPUT_PARQUET}"
    )

OUTPUT_DIR.mkdir(
    parents=True,
    exist_ok=True
)

parquet_file = pq.ParquetFile(INPUT_PARQUET)

bronze_rows = parquet_file.metadata.num_rows

print(f"\nInput file : {INPUT_PARQUET}")
print(f"Bronze rows: {bronze_rows:,}")


# ============================================================
# CREATE CSV
# ============================================================

written_rows = 0
rejected_rows = 0

columns = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
]

print("\nCreating Hadoop input...")


with open(
    OUTPUT_CSV,
    mode="w",
    encoding="utf-8",
    newline=""
) as csv_file:

    writer = csv.writer(csv_file)

    # Simple schema for Hadoop Streaming
    writer.writerow([
        "pickup_hour",
        "pickup_location_id"
    ])

    for batch in parquet_file.iter_batches(
        columns=columns,
        batch_size=BATCH_SIZE
    ):

        pickup_values = (
            batch.column(0)
            .to_pylist()
        )

        dropoff_values = (
            batch.column(1)
            .to_pylist()
        )

        location_values = (
            batch.column(2)
            .to_pylist()
        )

        for pickup, dropoff, location_id in zip(
            pickup_values,
            dropoff_values,
            location_values
        ):

            # -----------------------------------------------
            # Same HARD rules used for Silver
            # -----------------------------------------------

            if pickup is None or dropoff is None:
                rejected_rows += 1
                continue

            if not (
                JAN_START <= pickup < FEB_START
            ):
                rejected_rows += 1
                continue

            if dropoff <= pickup:
                rejected_rows += 1
                continue

            # -----------------------------------------------
            # Hadoop input record
            # -----------------------------------------------

            writer.writerow([
                pickup.hour,
                location_id
            ])

            written_rows += 1


# ============================================================
# VALIDATION
# ============================================================

output_size_mb = (
    os.path.getsize(OUTPUT_CSV)
    / (1024 * 1024)
)

print("\n" + "=" * 80)
print("HADOOP INPUT SUMMARY")
print("=" * 80)

print(
    f"Bronze rows          : "
    f"{bronze_rows:,}"
)

print(
    f"Rejected rows        : "
    f"{rejected_rows:,}"
)

print(
    f"Rows written to CSV  : "
    f"{written_rows:,}"
)

print(
    f"Output size          : "
    f"{output_size_mb:.2f} MB"
)

print(
    f"Output file          : "
    f"{OUTPUT_CSV}"
)

expected_rows = 2_963_736

print("\nValidation:")

if written_rows == expected_rows:
    print(
        "OK - Hadoop input matches "
        "the Silver core-valid row count."
    )
else:
    print(
        "WARNING - Unexpected number "
        "of output rows."
    )


print("\n" + "=" * 80)
print("MAPREDUCE INPUT PREPARATION COMPLETED")
print("=" * 80)