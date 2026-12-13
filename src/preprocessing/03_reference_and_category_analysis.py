from pathlib import Path
from collections import Counter
import csv

import pyarrow as pa
import pyarrow.parquet as pq


# =========================================================
# CONFIGURATION
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

TRIPS_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "yellow_tripdata_2024-01.parquet"
)

ZONES_PATH = (
    PROJECT_ROOT
    / "data"
    / "reference"
    / "taxi_zone_lookup.csv"
)

BATCH_SIZE = 100_000


# =========================================================
# VÉRIFICATION DES FICHIERS
# =========================================================

print("=" * 80)
print("NYC TLC - REFERENCE AND CATEGORICAL DATA ANALYSIS")
print("=" * 80)

if not TRIPS_PATH.exists():
    raise FileNotFoundError(
        f"Trip dataset introuvable : {TRIPS_PATH}"
    )

if not ZONES_PATH.exists():
    raise FileNotFoundError(
        f"Taxi zone lookup introuvable : {ZONES_PATH}"
    )


# =========================================================
# 1. LECTURE DU TAXI ZONE LOOKUP
# =========================================================

zone_lookup = {}

with open(
    ZONES_PATH,
    mode="r",
    encoding="utf-8-sig",
    newline=""
) as file:

    reader = csv.DictReader(file)

    for row in reader:

        location_id = int(row["LocationID"])

        zone_lookup[location_id] = {
            "borough": row["Borough"],
            "zone": row["Zone"],
            "service_zone": row["service_zone"],
        }


valid_zone_ids = set(zone_lookup.keys())

print("\n" + "=" * 80)
print("TAXI ZONE LOOKUP")
print("=" * 80)

print(
    f"Number of reference zones : "
    f"{len(valid_zone_ids):,}"
)

print(
    f"Minimum LocationID        : "
    f"{min(valid_zone_ids)}"
)

print(
    f"Maximum LocationID        : "
    f"{max(valid_zone_ids)}"
)


# =========================================================
# 2. AFFICHAGE DES DERNIÈRES ZONES DU LOOKUP
# =========================================================

print("\nLast reference zones:")

for location_id in sorted(valid_zone_ids)[-10:]:

    info = zone_lookup[location_id]

    print(
        f"{location_id:>3} | "
        f"{info['borough']:<15} | "
        f"{info['zone']:<35} | "
        f"{info['service_zone']}"
    )


# =========================================================
# 3. OUVERTURE DU DATASET TAXI
# =========================================================

parquet_file = pq.ParquetFile(TRIPS_PATH)

total_rows = parquet_file.metadata.num_rows

print("\n" + "=" * 80)
print("TRIP DATA")
print("=" * 80)

print(
    f"Total trips : "
    f"{total_rows:,}"
)


# =========================================================
# 4. COMPTEURS
# =========================================================

pickup_counter = Counter()

dropoff_counter = Counter()

payment_counter = Counter()

ratecode_counter = Counter()


invalid_pickup_counter = Counter()

invalid_dropoff_counter = Counter()


null_payment_type = 0

null_ratecode = 0

processed_rows = 0


# =========================================================
# 5. LECTURE PAR BATCH
# =========================================================

columns = [
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "RatecodeID",
]

print("\nAnalyse en cours...")


for batch in parquet_file.iter_batches(
    columns=columns,
    batch_size=BATCH_SIZE
):

    table = pa.Table.from_batches([batch])

    processed_rows += table.num_rows


    # -----------------------------------------------------
    # PICKUP ZONES
    # -----------------------------------------------------

    pickup_values = (
        table["PULocationID"]
        .combine_chunks()
        .to_pylist()
    )

    for location_id in pickup_values:

        if location_id is None:
            continue

        pickup_counter[location_id] += 1

        if location_id not in valid_zone_ids:
            invalid_pickup_counter[location_id] += 1


    # -----------------------------------------------------
    # DROPOFF ZONES
    # -----------------------------------------------------

    dropoff_values = (
        table["DOLocationID"]
        .combine_chunks()
        .to_pylist()
    )

    for location_id in dropoff_values:

        if location_id is None:
            continue

        dropoff_counter[location_id] += 1

        if location_id not in valid_zone_ids:
            invalid_dropoff_counter[location_id] += 1


    # -----------------------------------------------------
    # PAYMENT TYPE
    # -----------------------------------------------------

    payment_values = (
        table["payment_type"]
        .combine_chunks()
        .to_pylist()
    )

    for value in payment_values:

        if value is None:
            null_payment_type += 1

        else:
            payment_counter[value] += 1


    # -----------------------------------------------------
    # RATE CODE
    # -----------------------------------------------------

    ratecode_values = (
        table["RatecodeID"]
        .combine_chunks()
        .to_pylist()
    )

    for value in ratecode_values:

        if value is None:
            null_ratecode += 1

        else:
            ratecode_counter[value] += 1


# =========================================================
# 6. VALIDATION DU NOMBRE DE LIGNES
# =========================================================

print(
    f"\nRows processed : "
    f"{processed_rows:,}"
)

if processed_rows != total_rows:

    print(
        "WARNING: processed rows != total rows"
    )


# =========================================================
# 7. INVALID LOCATION IDs
# =========================================================

invalid_pickup_total = sum(
    invalid_pickup_counter.values()
)

invalid_dropoff_total = sum(
    invalid_dropoff_counter.values()
)


def percentage(count):
    return (
        count / total_rows * 100
        if total_rows
        else 0
    )


print("\n" + "=" * 80)
print("LOCATION ID VALIDATION")
print("=" * 80)

print(
    f"Invalid pickup LocationID  : "
    f"{invalid_pickup_total:,} "
    f"({percentage(invalid_pickup_total):.4f} %)"
)

print(
    f"Invalid dropoff LocationID : "
    f"{invalid_dropoff_total:,} "
    f"({percentage(invalid_dropoff_total):.4f} %)"
)


if invalid_pickup_counter:

    print("\nInvalid pickup IDs:")

    for location_id, count in (
        invalid_pickup_counter.most_common()
    ):

        print(
            f"ID={location_id} | "
            f"count={count:,}"
        )


if invalid_dropoff_counter:

    print("\nInvalid dropoff IDs:")

    for location_id, count in (
        invalid_dropoff_counter.most_common()
    ):

        print(
            f"ID={location_id} | "
            f"count={count:,}"
        )


# =========================================================
# 8. TOP PICKUP ZONES
# =========================================================

print("\n" + "=" * 80)
print("TOP 10 PICKUP ZONES")
print("=" * 80)

for location_id, count in pickup_counter.most_common(10):

    info = zone_lookup.get(
        location_id,
        {
            "borough": "UNKNOWN",
            "zone": "UNKNOWN",
            "service_zone": "UNKNOWN",
        }
    )

    print(
        f"ID={location_id:<3} | "
        f"{info['borough']:<15} | "
        f"{info['zone']:<35} | "
        f"{count:>10,}"
    )


# =========================================================
# 9. TOP DROPOFF ZONES
# =========================================================

print("\n" + "=" * 80)
print("TOP 10 DROPOFF ZONES")
print("=" * 80)

for location_id, count in dropoff_counter.most_common(10):

    info = zone_lookup.get(
        location_id,
        {
            "borough": "UNKNOWN",
            "zone": "UNKNOWN",
            "service_zone": "UNKNOWN",
        }
    )

    print(
        f"ID={location_id:<3} | "
        f"{info['borough']:<15} | "
        f"{info['zone']:<35} | "
        f"{count:>10,}"
    )


# =========================================================
# 10. PAYMENT TYPE DISTRIBUTION
# =========================================================

print("\n" + "=" * 80)
print("PAYMENT TYPE DISTRIBUTION")
print("=" * 80)

payment_labels = {
    0: "Unknown / missing category",
    1: "Credit card",
    2: "Cash",
    3: "No charge",
    4: "Dispute",
    5: "Unknown",
    6: "Voided trip",
}

for value, count in sorted(
    payment_counter.items()
):

    label = payment_labels.get(
        value,
        "Other / undocumented"
    )

    print(
        f"{value:<3} | "
        f"{label:<30} | "
        f"{count:>10,} | "
        f"{percentage(count):>7.3f} %"
    )

print(
    f"\nNULL payment_type : "
    f"{null_payment_type:,}"
)


# =========================================================
# 11. RATECODE DISTRIBUTION
# =========================================================

print("\n" + "=" * 80)
print("RATECODE DISTRIBUTION")
print("=" * 80)

ratecode_labels = {
    1: "Standard rate",
    2: "JFK",
    3: "Newark",
    4: "Nassau / Westchester",
    5: "Negotiated fare",
    6: "Group ride",
    99: "Null / unknown code",
}

for value, count in sorted(
    ratecode_counter.items()
):

    label = ratecode_labels.get(
        value,
        "Other / undocumented"
    )

    print(
        f"{value:<3} | "
        f"{label:<30} | "
        f"{count:>10,} | "
        f"{percentage(count):>7.3f} %"
    )

print(
    f"\nNULL RatecodeID : "
    f"{null_ratecode:,}"
)


# =========================================================
# FIN
# =========================================================

print("\n" + "=" * 80)
print(
    "REFERENCE AND CATEGORICAL ANALYSIS "
    "COMPLETED SUCCESSFULLY"
)
print("=" * 80)