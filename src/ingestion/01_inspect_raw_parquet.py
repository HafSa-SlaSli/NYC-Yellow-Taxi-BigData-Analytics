from pathlib import Path
import pyarrow.parquet as pq

# ---------------------------------------------------------
# 1. Chemin du dataset
# ---------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "yellow_tripdata_2024-01.parquet"
)

print("=" * 70)
print("NYC TLC YELLOW TAXI - INITIAL DATA INSPECTION")
print("=" * 70)

print(f"\nDataset path : {DATA_PATH}")

# ---------------------------------------------------------
# 2. Vérification de l'existence du fichier
# ---------------------------------------------------------
if not DATA_PATH.exists():
    raise FileNotFoundError(
        f"Dataset introuvable : {DATA_PATH}"
    )

file_size_mb = DATA_PATH.stat().st_size / (1024 * 1024)

print(f"File size    : {file_size_mb:.2f} MB")

# ---------------------------------------------------------
# 3. Lecture des métadonnées Parquet
#    Sans charger tout le dataset en RAM
# ---------------------------------------------------------
parquet_file = pq.ParquetFile(DATA_PATH)

metadata = parquet_file.metadata

print("\n" + "=" * 70)
print("DATASET DIMENSIONS")
print("=" * 70)

print(f"Number of rows       : {metadata.num_rows:,}")
print(f"Number of columns    : {metadata.num_columns}")
print(f"Number of row groups : {metadata.num_row_groups}")

# ---------------------------------------------------------
# 4. Affichage du schéma
# ---------------------------------------------------------
print("\n" + "=" * 70)
print("SCHEMA")
print("=" * 70)

print(parquet_file.schema_arrow)

# ---------------------------------------------------------
# 5. Lecture uniquement des 5 premières lignes
# ---------------------------------------------------------
print("\n" + "=" * 70)
print("FIRST 5 ROWS")
print("=" * 70)

batch_iterator = parquet_file.iter_batches(batch_size=5)

first_batch = next(batch_iterator)

table = first_batch.to_pandas()

print(table.to_string(index=False))

print("\n" + "=" * 70)
print("INSPECTION COMPLETED SUCCESSFULLY")
print("=" * 70)