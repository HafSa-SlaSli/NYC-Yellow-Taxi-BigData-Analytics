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


# =========================================================
# FONCTIONS UTILITAIRES
# =========================================================

def count_true(mask):
    """
    Compte le nombre de True dans un masque PyArrow.

    Les valeurs NULL du masque sont considérées comme False.
    """
    mask = pc.fill_null(mask, False)

    result = pc.sum(
        pc.cast(mask, pa.int64())
    )

    if result is None or not result.is_valid:
        return 0

    return result.as_py()


def update_min(current_value, new_value):
    """
    Met à jour une valeur minimale globale.
    """
    if new_value is None:
        return current_value

    if current_value is None:
        return new_value

    return min(current_value, new_value)


def update_max(current_value, new_value):
    """
    Met à jour une valeur maximale globale.
    """
    if new_value is None:
        return current_value

    if current_value is None:
        return new_value

    return max(current_value, new_value)


def show_metric(label, count, total_rows):
    """
    Affiche un nombre de lignes et son pourcentage.
    """
    percentage = (count / total_rows) * 100 if total_rows else 0

    print(
        f"{label:<45}"
        f"{count:>12,}"
        f"  ({percentage:>8.4f} %)"
    )


# =========================================================
# DÉBUT DU PROGRAMME
# =========================================================

print("=" * 80)
print("NYC TLC YELLOW TAXI - DATA QUALITY ASSESSMENT")
print("=" * 80)

print(f"\nDataset : {DATA_PATH}")


# =========================================================
# 1. VÉRIFICATION DU FICHIER
# =========================================================

if not DATA_PATH.exists():
    raise FileNotFoundError(
        f"\nDataset introuvable :\n{DATA_PATH}"
    )


# =========================================================
# 2. OUVERTURE DU FICHIER PARQUET
# =========================================================

parquet_file = pq.ParquetFile(DATA_PATH)

metadata = parquet_file.metadata

total_rows = metadata.num_rows

print(f"Total rows : {total_rows:,}")


# =========================================================
# 3. COLONNES À ANALYSER
# =========================================================

columns = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "fare_amount",
    "total_amount",
]


# =========================================================
# 4. COMPTEURS
# =========================================================

null_counts = {
    column: 0
    for column in columns
}

invalid_duration = 0

zero_distance = 0
negative_distance = 0

negative_fare = 0
negative_total = 0

zero_passengers = 0
negative_passengers = 0

invalid_pickup_zone = 0
invalid_dropoff_zone = 0

outside_january = 0


# =========================================================
# 5. MIN / MAX
# =========================================================

min_distance = None
max_distance = None

min_fare = None
max_fare = None

min_total = None
max_total = None

min_passengers = None
max_passengers = None

min_pickup_datetime = None
max_pickup_datetime = None

min_dropoff_datetime = None
max_dropoff_datetime = None


# =========================================================
# 6. LIMITES TEMPORELLES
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
# 7. LECTURE PAR BATCH
# =========================================================

print("\nAnalyse des données en cours...")

processed_rows = 0

for batch in parquet_file.iter_batches(
    columns=columns,
    batch_size=BATCH_SIZE
):

    table = pa.Table.from_batches([batch])

    batch_rows = table.num_rows

    processed_rows += batch_rows


    # -----------------------------------------------------
    # NULL VALUES
    # -----------------------------------------------------

    for column in columns:
        null_counts[column] += table[column].null_count


    # -----------------------------------------------------
    # RÉCUPÉRATION DES COLONNES
    # -----------------------------------------------------

    pickup = table["tpep_pickup_datetime"]

    dropoff = table["tpep_dropoff_datetime"]

    passengers = table["passenger_count"]

    distance = table["trip_distance"]

    pickup_zone = table["PULocationID"]

    dropoff_zone = table["DOLocationID"]

    fare = table["fare_amount"]

    total = table["total_amount"]


    # =====================================================
    # 8. CONTRÔLES TEMPORELS
    # =====================================================

    valid_time = pc.and_(
        pc.is_valid(pickup),
        pc.is_valid(dropoff)
    )

    duration_invalid_mask = pc.and_(
        valid_time,
        pc.less_equal(
            dropoff,
            pickup
        )
    )

    invalid_duration += count_true(
        duration_invalid_mask
    )


    # -----------------------------------------------------
    # PICKUP HORS JANVIER 2024
    # -----------------------------------------------------

    pickup_before_january = pc.less(
        pickup,
        jan_start
    )

    pickup_after_january = pc.greater_equal(
        pickup,
        feb_start
    )

    pickup_outside_january = pc.or_(
        pickup_before_january,
        pickup_after_january
    )

    outside_january += count_true(
        pickup_outside_january
    )


    # =====================================================
    # 9. DISTANCE
    # =====================================================

    zero_distance += count_true(
        pc.equal(
            distance,
            0
        )
    )

    negative_distance += count_true(
        pc.less(
            distance,
            0
        )
    )


    # =====================================================
    # 10. FARES
    # =====================================================

    negative_fare += count_true(
        pc.less(
            fare,
            0
        )
    )

    negative_total += count_true(
        pc.less(
            total,
            0
        )
    )


    # =====================================================
    # 11. PASSAGERS
    # =====================================================

    zero_passengers += count_true(
        pc.equal(
            passengers,
            0
        )
    )

    negative_passengers += count_true(
        pc.less(
            passengers,
            0
        )
    )


    # =====================================================
    # 12. LOCATION IDs
    # =====================================================

    # Les IDs <= 0 sont considérés comme invalides
    # pour cette première évaluation.

    invalid_pickup_zone += count_true(
        pc.less_equal(
            pickup_zone,
            0
        )
    )

    invalid_dropoff_zone += count_true(
        pc.less_equal(
            dropoff_zone,
            0
        )
    )


    # =====================================================
    # 13. MIN / MAX
    # =====================================================

    distance_min_batch = pc.min(distance).as_py()

    distance_max_batch = pc.max(distance).as_py()

    fare_min_batch = pc.min(fare).as_py()

    fare_max_batch = pc.max(fare).as_py()

    total_min_batch = pc.min(total).as_py()

    total_max_batch = pc.max(total).as_py()

    passengers_min_batch = pc.min(
        passengers
    ).as_py()

    passengers_max_batch = pc.max(
        passengers
    ).as_py()

    pickup_min_batch = pc.min(
        pickup
    ).as_py()

    pickup_max_batch = pc.max(
        pickup
    ).as_py()

    dropoff_min_batch = pc.min(
        dropoff
    ).as_py()

    dropoff_max_batch = pc.max(
        dropoff
    ).as_py()


    min_distance = update_min(
        min_distance,
        distance_min_batch
    )

    max_distance = update_max(
        max_distance,
        distance_max_batch
    )

    min_fare = update_min(
        min_fare,
        fare_min_batch
    )

    max_fare = update_max(
        max_fare,
        fare_max_batch
    )

    min_total = update_min(
        min_total,
        total_min_batch
    )

    max_total = update_max(
        max_total,
        total_max_batch
    )

    min_passengers = update_min(
        min_passengers,
        passengers_min_batch
    )

    max_passengers = update_max(
        max_passengers,
        passengers_max_batch
    )

    min_pickup_datetime = update_min(
        min_pickup_datetime,
        pickup_min_batch
    )

    max_pickup_datetime = update_max(
        max_pickup_datetime,
        pickup_max_batch
    )

    min_dropoff_datetime = update_min(
        min_dropoff_datetime,
        dropoff_min_batch
    )

    max_dropoff_datetime = update_max(
        max_dropoff_datetime,
        dropoff_max_batch
    )


# =========================================================
# 14. VÉRIFICATION DU NOMBRE DE LIGNES TRAITÉES
# =========================================================

print(
    f"Rows processed : {processed_rows:,}"
)

if processed_rows != total_rows:

    print(
        "WARNING: le nombre de lignes traitées "
        "est différent du nombre de lignes du fichier."
    )


# =========================================================
# 15. AFFICHAGE DES VALEURS NULL
# =========================================================

print("\n" + "=" * 80)
print("NULL VALUES")
print("=" * 80)

for column, count in null_counts.items():

    show_metric(
        column,
        count,
        total_rows
    )


# =========================================================
# 16. AFFICHAGE DES RÈGLES DE QUALITÉ
# =========================================================

print("\n" + "=" * 80)
print("QUALITY RULES")
print("=" * 80)

show_metric(
    "Duration <= 0",
    invalid_duration,
    total_rows
)

show_metric(
    "Trip distance = 0",
    zero_distance,
    total_rows
)

show_metric(
    "Trip distance < 0",
    negative_distance,
    total_rows
)

show_metric(
    "Fare amount < 0",
    negative_fare,
    total_rows
)

show_metric(
    "Total amount < 0",
    negative_total,
    total_rows
)

show_metric(
    "Passenger count = 0",
    zero_passengers,
    total_rows
)

show_metric(
    "Passenger count < 0",
    negative_passengers,
    total_rows
)

show_metric(
    "Invalid pickup zone ID <= 0",
    invalid_pickup_zone,
    total_rows
)

show_metric(
    "Invalid dropoff zone ID <= 0",
    invalid_dropoff_zone,
    total_rows
)

show_metric(
    "Pickup outside January 2024",
    outside_january,
    total_rows
)


# =========================================================
# 17. MIN / MAX
# =========================================================

print("\n" + "=" * 80)
print("MIN / MAX VALUES")
print("=" * 80)

print(
    f"Trip distance    : "
    f"min={min_distance} | "
    f"max={max_distance}"
)

print(
    f"Fare amount      : "
    f"min={min_fare} | "
    f"max={max_fare}"
)

print(
    f"Total amount     : "
    f"min={min_total} | "
    f"max={max_total}"
)

print(
    f"Passenger count  : "
    f"min={min_passengers} | "
    f"max={max_passengers}"
)

print(
    f"Pickup datetime  : "
    f"min={min_pickup_datetime} | "
    f"max={max_pickup_datetime}"
)

print(
    f"Dropoff datetime : "
    f"min={min_dropoff_datetime} | "
    f"max={max_dropoff_datetime}"
)


# =========================================================
# FIN
# =========================================================

print("\n" + "=" * 80)
print("DATA QUALITY ASSESSMENT COMPLETED SUCCESSFULLY")
print("=" * 80)