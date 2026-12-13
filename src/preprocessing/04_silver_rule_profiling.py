from pathlib import Path
from collections import Counter

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


# =========================================================
# CONFIGURATION
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "yellow_tripdata_2024-01.parquet"
)

BATCH_SIZE = 100_000


# =========================================================
# UTILITIES
# =========================================================

def count_true(mask):
    mask = pc.fill_null(mask, False)

    result = pc.sum(
        pc.cast(mask, pa.int64())
    )

    if result is None or not result.is_valid:
        return 0

    return result.as_py()


def pct(count, total):
    return (count / total * 100) if total else 0


# =========================================================
# OPEN DATASET
# =========================================================

print("=" * 80)
print("NYC TLC - SILVER RULE PROFILING")
print("=" * 80)

if not DATA_PATH.exists():
    raise FileNotFoundError(
        f"Dataset introuvable : {DATA_PATH}"
    )

pf = pq.ParquetFile(DATA_PATH)

total_rows = pf.metadata.num_rows

print(f"\nTotal rows : {total_rows:,}")


# =========================================================
# COUNTERS
# =========================================================

passenger_null = 0
payment_flex = 0
ratecode_null = 0

passenger_null_and_flex = 0
ratecode_null_and_flex = 0
all_three = 0

pickup_264 = 0
pickup_265 = 0
dropoff_264 = 0
dropoff_265 = 0

negative_fare_by_payment = Counter()
negative_total_by_payment = Counter()

zero_distance_by_payment = Counter()

processed_rows = 0


# =========================================================
# BATCH ANALYSIS
# =========================================================

columns = [
    "passenger_count",
    "payment_type",
    "RatecodeID",
    "trip_distance",
    "fare_amount",
    "total_amount",
    "PULocationID",
    "DOLocationID",
]

print("\nAnalyse des overlaps et catégories...")


for batch in pf.iter_batches(
    columns=columns,
    batch_size=BATCH_SIZE
):
    table = pa.Table.from_batches([batch])

    processed_rows += table.num_rows

    passengers = table["passenger_count"]
    payment = table["payment_type"]
    ratecode = table["RatecodeID"]

    distance = table["trip_distance"]
    fare = table["fare_amount"]
    total = table["total_amount"]

    pickup_zone = table["PULocationID"]
    dropoff_zone = table["DOLocationID"]

    # -----------------------------------------------------
    # NULL / FLEX FARE OVERLAP
    # -----------------------------------------------------

    passenger_null_mask = pc.is_null(passengers)

    payment_flex_mask = pc.equal(
        payment,
        0
    )

    ratecode_null_mask = pc.is_null(ratecode)

    passenger_null += count_true(
        passenger_null_mask
    )

    payment_flex += count_true(
        payment_flex_mask
    )

    ratecode_null += count_true(
        ratecode_null_mask
    )

    passenger_null_and_flex += count_true(
        pc.and_(
            passenger_null_mask,
            payment_flex_mask
        )
    )

    ratecode_null_and_flex += count_true(
        pc.and_(
            ratecode_null_mask,
            payment_flex_mask
        )
    )

    all_three += count_true(
        pc.and_(
            passenger_null_mask,
            pc.and_(
                payment_flex_mask,
                ratecode_null_mask
            )
        )
    )

    # -----------------------------------------------------
    # SPECIAL TAXI ZONES
    # -----------------------------------------------------

    pickup_264 += count_true(
        pc.equal(pickup_zone, 264)
    )

    pickup_265 += count_true(
        pc.equal(pickup_zone, 265)
    )

    dropoff_264 += count_true(
        pc.equal(dropoff_zone, 264)
    )

    dropoff_265 += count_true(
        pc.equal(dropoff_zone, 265)
    )

    # -----------------------------------------------------
    # NEGATIVE FARES / ZERO DISTANCE BY PAYMENT TYPE
    # -----------------------------------------------------

    payment_values = payment.to_pylist()
    fare_values = fare.to_pylist()
    total_values = total.to_pylist()
    distance_values = distance.to_pylist()

    for pay, fare_value, total_value, dist_value in zip(
        payment_values,
        fare_values,
        total_values,
        distance_values
    ):
        if pay is None:
            pay = "NULL"

        if fare_value is not None and fare_value < 0:
            negative_fare_by_payment[pay] += 1

        if total_value is not None and total_value < 0:
            negative_total_by_payment[pay] += 1

        if dist_value is not None and dist_value == 0:
            zero_distance_by_payment[pay] += 1


# =========================================================
# RESULTS - OVERLAPS
# =========================================================

print(f"\nRows processed : {processed_rows:,}")

print("\n" + "=" * 80)
print("NULL / FLEX FARE OVERLAP")
print("=" * 80)

print(
    f"Passenger NULL              : "
    f"{passenger_null:,}"
)

print(
    f"payment_type = 0 (Flex Fare): "
    f"{payment_flex:,}"
)

print(
    f"RatecodeID NULL             : "
    f"{ratecode_null:,}"
)

print(
    f"\nPassenger NULL AND Flex Fare : "
    f"{passenger_null_and_flex:,}"
)

print(
    f"Ratecode NULL AND Flex Fare  : "
    f"{ratecode_null_and_flex:,}"
)

print(
    f"All three conditions         : "
    f"{all_three:,}"
)


# =========================================================
# SPECIAL ZONES
# =========================================================

print("\n" + "=" * 80)
print("SPECIAL TAXI ZONES")
print("=" * 80)

for label, value in [
    ("Pickup zone 264 (Unknown / N/A)", pickup_264),
    ("Pickup zone 265 (Outside NYC)", pickup_265),
    ("Dropoff zone 264 (Unknown / N/A)", dropoff_264),
    ("Dropoff zone 265 (Outside NYC)", dropoff_265),
]:
    print(
        f"{label:<40}"
        f"{value:>10,} "
        f"({pct(value, total_rows):.4f} %)"
    )


# =========================================================
# PAYMENT ANALYSIS
# =========================================================

payment_labels = {
    0: "Flex Fare",
    1: "Credit card",
    2: "Cash",
    3: "No charge",
    4: "Dispute",
    5: "Unknown",
    6: "Voided trip",
    "NULL": "NULL",
}


print("\n" + "=" * 80)
print("NEGATIVE FARE BY PAYMENT TYPE")
print("=" * 80)

for payment_code, count in sorted(
    negative_fare_by_payment.items(),
    key=lambda x: str(x[0])
):
    label = payment_labels.get(
        payment_code,
        "Other"
    )

    print(
        f"{str(payment_code):<5} | "
        f"{label:<20} | "
        f"{count:>10,}"
    )


print("\n" + "=" * 80)
print("NEGATIVE TOTAL BY PAYMENT TYPE")
print("=" * 80)

for payment_code, count in sorted(
    negative_total_by_payment.items(),
    key=lambda x: str(x[0])
):
    label = payment_labels.get(
        payment_code,
        "Other"
    )

    print(
        f"{str(payment_code):<5} | "
        f"{label:<20} | "
        f"{count:>10,}"
    )


print("\n" + "=" * 80)
print("ZERO DISTANCE BY PAYMENT TYPE")
print("=" * 80)

for payment_code, count in sorted(
    zero_distance_by_payment.items(),
    key=lambda x: str(x[0])
):
    label = payment_labels.get(
        payment_code,
        "Other"
    )

    print(
        f"{str(payment_code):<5} | "
        f"{label:<20} | "
        f"{count:>10,}"
    )


# =========================================================
# QUANTILES
# =========================================================

print("\n" + "=" * 80)
print("QUANTILES")
print("=" * 80)

quantiles = [
    0.50,
    0.90,
    0.95,
    0.99,
    0.995,
    0.999,
    0.9999,
]


def print_quantiles(column_name):

    table = pq.read_table(
        DATA_PATH,
        columns=[column_name]
    )

    values = table[column_name]

    q_values = pc.quantile(
        values,
        q=quantiles
    )

    print(f"\n{column_name}")

    for q, value in zip(
        quantiles,
        q_values.to_pylist()
    ):
        print(
            f"  q={q:<7} -> {value}"
        )

    del table
    del values
    del q_values


print_quantiles("trip_distance")
print_quantiles("fare_amount")
print_quantiles("total_amount")


# =========================================================
# DURATION QUANTILES
# =========================================================

print("\nTrip duration (minutes)")

time_table = pq.read_table(
    DATA_PATH,
    columns=[
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
    ]
)

pickup = time_table["tpep_pickup_datetime"]
dropoff = time_table["tpep_dropoff_datetime"]

duration = pc.subtract(
    dropoff,
    pickup
)

duration_microseconds = pc.cast(
    duration,
    pa.int64()
)

duration_minutes = pc.divide(
    duration_microseconds,
    60_000_000
)

duration_q = pc.quantile(
    duration_minutes,
    q=quantiles
)

for q, value in zip(
    quantiles,
    duration_q.to_pylist()
):
    print(
        f"  q={q:<7} -> {value}"
    )


# =========================================================
# FIN
# =========================================================

print("\n" + "=" * 80)
print("SILVER RULE PROFILING COMPLETED SUCCESSFULLY")
print("=" * 80)