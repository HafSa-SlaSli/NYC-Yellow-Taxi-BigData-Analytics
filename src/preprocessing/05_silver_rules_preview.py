from pathlib import Path
from datetime import datetime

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

# Seuils conservateurs utilisés uniquement comme FLAGS
MAX_DISTANCE_MILES = 100.0
MAX_DURATION_MINUTES = 240.0
MAX_FARE_AMOUNT = 500.0
MAX_TOTAL_AMOUNT = 500.0


# =========================================================
# UTILITAIRES
# =========================================================

def count_true(mask):
    """
    Compte les valeurs True d'un masque PyArrow.
    Les valeurs NULL sont considérées comme False.
    """

    mask = pc.fill_null(mask, False)

    result = pc.sum(
        pc.cast(mask, pa.int64())
    )

    if result is None or not result.is_valid:
        return 0

    return result.as_py()


def show_metric(label, count, total):
    percentage = (count / total * 100) if total else 0

    print(
        f"{label:<48}"
        f"{count:>12,} "
        f"({percentage:>8.4f} %)"
    )


# =========================================================
# OUVERTURE DU DATASET
# =========================================================

print("=" * 82)
print("NYC TLC - SILVER RULES PREVIEW")
print("=" * 82)

if not DATA_PATH.exists():
    raise FileNotFoundError(
        f"Dataset introuvable : {DATA_PATH}"
    )

pf = pq.ParquetFile(DATA_PATH)

total_rows = pf.metadata.num_rows

print(f"\nTotal Bronze rows : {total_rows:,}")


# =========================================================
# LIMITES TEMPORELLES
# =========================================================

jan_start = pa.scalar(
    datetime(2024, 1, 1, 0, 0, 0),
    type=pa.timestamp("us")
)

feb_start = pa.scalar(
    datetime(2024, 2, 1, 0, 0, 0),
    type=pa.timestamp("us")
)


# =========================================================
# COMPTEURS HARD REJECTION
# =========================================================

outside_month_count = 0
invalid_duration_count = 0

hard_reject_count = 0
silver_core_valid_count = 0


# =========================================================
# COMPTEURS QUALITY FLAGS
# =========================================================

zero_distance_count = 0
distance_outlier_count = 0

long_duration_count = 0

negative_fare_count = 0
negative_total_count = 0

fare_outlier_count = 0
total_outlier_count = 0

missing_passenger_count = 0
flex_fare_count = 0

special_pickup_zone_count = 0
special_dropoff_zone_count = 0


processed_rows = 0


# =========================================================
# COLONNES
# =========================================================

columns = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "payment_type",
    "trip_distance",
    "fare_amount",
    "total_amount",
    "PULocationID",
    "DOLocationID",
]


# =========================================================
# TRAITEMENT PAR BATCH
# =========================================================

print("\nAnalyse des règles Silver en cours...")


for batch in pf.iter_batches(
    columns=columns,
    batch_size=BATCH_SIZE
):

    table = pa.Table.from_batches([batch])

    processed_rows += table.num_rows


    pickup = table["tpep_pickup_datetime"]
    dropoff = table["tpep_dropoff_datetime"]

    passengers = table["passenger_count"]
    payment = table["payment_type"]

    distance = table["trip_distance"]

    fare = table["fare_amount"]
    total = table["total_amount"]

    pickup_zone = table["PULocationID"]
    dropoff_zone = table["DOLocationID"]


    # =====================================================
    # 1. HARD REJECTION RULES
    # =====================================================

    outside_month = pc.or_(
        pc.less(
            pickup,
            jan_start
        ),
        pc.greater_equal(
            pickup,
            feb_start
        )
    )

    invalid_duration = pc.less_equal(
        dropoff,
        pickup
    )

    outside_month_count += count_true(
        outside_month
    )

    invalid_duration_count += count_true(
        invalid_duration
    )


    # UNION réelle des règles de rejet
    hard_reject_mask = pc.or_(
        outside_month,
        invalid_duration
    )

    batch_rejected = count_true(
        hard_reject_mask
    )

    hard_reject_count += batch_rejected

    silver_core_valid_count += (
        table.num_rows - batch_rejected
    )


    # =====================================================
    # 2. DURATION FLAG
    # =====================================================

    duration = pc.subtract(
        dropoff,
        pickup
    )

    duration_microseconds = pc.cast(
        duration,
        pa.int64()
    )

    max_duration_us = int(
        MAX_DURATION_MINUTES
        * 60
        * 1_000_000
    )

    long_duration_mask = pc.greater(
        duration_microseconds,
        max_duration_us
    )

    long_duration_count += count_true(
        long_duration_mask
    )


    # =====================================================
    # 3. DISTANCE FLAGS
    # =====================================================

    zero_distance_count += count_true(
        pc.equal(
            distance,
            0
        )
    )

    distance_outlier_count += count_true(
        pc.greater(
            distance,
            MAX_DISTANCE_MILES
        )
    )


    # =====================================================
    # 4. MONETARY FLAGS
    # =====================================================

    negative_fare_count += count_true(
        pc.less(
            fare,
            0
        )
    )

    negative_total_count += count_true(
        pc.less(
            total,
            0
        )
    )

    fare_outlier_count += count_true(
        pc.greater(
            fare,
            MAX_FARE_AMOUNT
        )
    )

    total_outlier_count += count_true(
        pc.greater(
            total,
            MAX_TOTAL_AMOUNT
        )
    )


    # =====================================================
    # 5. PASSENGER / FLEX FARE FLAGS
    # =====================================================

    missing_passenger_count += count_true(
        pc.is_null(
            passengers
        )
    )

    flex_fare_count += count_true(
        pc.equal(
            payment,
            0
        )
    )


    # =====================================================
    # 6. SPECIAL GEOGRAPHIC ZONES
    # =====================================================

    special_pickup_zone_mask = pc.or_(
        pc.equal(
            pickup_zone,
            264
        ),
        pc.equal(
            pickup_zone,
            265
        )
    )

    special_dropoff_zone_mask = pc.or_(
        pc.equal(
            dropoff_zone,
            264
        ),
        pc.equal(
            dropoff_zone,
            265
        )
    )

    special_pickup_zone_count += count_true(
        special_pickup_zone_mask
    )

    special_dropoff_zone_count += count_true(
        special_dropoff_zone_mask
    )


# =========================================================
# VALIDATION
# =========================================================

print(
    f"\nRows processed : "
    f"{processed_rows:,}"
)

if processed_rows != total_rows:

    print(
        "WARNING: processed rows != metadata rows"
    )


# =========================================================
# HARD REJECTION RESULTS
# =========================================================

print("\n" + "=" * 82)
print("HARD SILVER REJECTION RULES")
print("=" * 82)

show_metric(
    "Pickup outside January 2024",
    outside_month_count,
    total_rows
)

show_metric(
    "Dropoff <= pickup",
    invalid_duration_count,
    total_rows
)

print("-" * 82)

show_metric(
    "UNION - Rows rejected to quarantine",
    hard_reject_count,
    total_rows
)

show_metric(
    "Rows accepted as Silver core-valid",
    silver_core_valid_count,
    total_rows
)


# =========================================================
# QUALITY FLAGS
# =========================================================

print("\n" + "=" * 82)
print("QUALITY FLAGS - KEPT IN SILVER")
print("=" * 82)

show_metric(
    "Trip distance = 0",
    zero_distance_count,
    total_rows
)

show_metric(
    f"Trip distance > {MAX_DISTANCE_MILES} miles",
    distance_outlier_count,
    total_rows
)

show_metric(
    f"Trip duration > {MAX_DURATION_MINUTES} min",
    long_duration_count,
    total_rows
)

show_metric(
    "Fare amount < 0",
    negative_fare_count,
    total_rows
)

show_metric(
    "Total amount < 0",
    negative_total_count,
    total_rows
)

show_metric(
    f"Fare amount > {MAX_FARE_AMOUNT} USD",
    fare_outlier_count,
    total_rows
)

show_metric(
    f"Total amount > {MAX_TOTAL_AMOUNT} USD",
    total_outlier_count,
    total_rows
)

show_metric(
    "Passenger count is NULL",
    missing_passenger_count,
    total_rows
)

show_metric(
    "payment_type = 0 (Flex Fare)",
    flex_fare_count,
    total_rows
)

show_metric(
    "Pickup zone = 264 or 265",
    special_pickup_zone_count,
    total_rows
)

show_metric(
    "Dropoff zone = 264 or 265",
    special_dropoff_zone_count,
    total_rows
)


# =========================================================
# SUMMARY
# =========================================================

removed_percentage = (
    hard_reject_count
    / total_rows
    * 100
)

print("\n" + "=" * 82)
print("SILVER PREVIEW SUMMARY")
print("=" * 82)

print(
    f"Before cleaning : "
    f"{total_rows:,}"
)

print(
    f"Rejected        : "
    f"{hard_reject_count:,}"
)

print(
    f"After cleaning  : "
    f"{silver_core_valid_count:,}"
)

print(
    f"Removed         : "
    f"{removed_percentage:.4f} %"
)

print(
    "\nIMPORTANT:"
)

print(
    "Quality-flagged rows above are NOT automatically deleted."
)

print(
    "They remain available in Silver for task-specific Gold analyses."
)


print("\n" + "=" * 82)
print("SILVER RULES PREVIEW COMPLETED SUCCESSFULLY")
print("=" * 82)