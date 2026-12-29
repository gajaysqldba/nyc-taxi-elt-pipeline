import duckdb
from pathlib import Path

BASE_DIR = Path(__file__).parent
FILE = BASE_DIR / "yellow_tripdata_2025-01.parquet"
OUT_DIR = BASE_DIR / "diagnostics"
OUT_DIR.mkdir(parents=True, exist_ok=True)

con = duckdb.connect()

# 1. Negative fares grouped by payment_type
con.execute(f"""
    COPY (
        SELECT
            payment_type,
            COUNT(*) AS rows,
            ROUND(MIN(fare_amount), 2) AS min_fare,
            ROUND(MAX(fare_amount), 2) AS max_fare,
            ROUND(AVG(fare_amount), 2) AS avg_fare
        FROM '{FILE}'
        WHERE fare_amount < 0
        GROUP BY payment_type
        ORDER BY rows DESC
    ) TO '{OUT_DIR / "diag_negative_fares.csv"}' (HEADER, DELIMITER ',')
""")

# 2. Null or zero passengers grouped by VendorID & payment_type
con.execute(f"""
    COPY (
        SELECT
            VendorID,
            payment_type,
            COUNT(*) FILTER (WHERE passenger_count IS NULL) AS null_pax,
            COUNT(*) FILTER (WHERE passenger_count = 0) AS zero_pax,
            COUNT(*) AS total_affected
        FROM '{FILE}'
        WHERE passenger_count IS NULL OR passenger_count = 0
        GROUP BY VendorID, payment_type
        ORDER BY total_affected DESC
    ) TO '{OUT_DIR / "diag_passenger_count.csv"}' (HEADER, DELIMITER ',')
""")

# 3. Zero or negative distance grouped by RatecodeID
con.execute(f"""
    COPY (
        SELECT
            RatecodeID,
            COUNT(*) AS rows,
            ROUND(AVG(fare_amount), 2) AS avg_fare,
            COUNT(*) FILTER (WHERE fare_amount > 0) AS positive_fare_rows,
            COUNT(*) FILTER (WHERE fare_amount <= 0) AS zero_or_neg_fare_rows
        FROM '{FILE}'
        WHERE trip_distance <= 0
        GROUP BY RatecodeID
        ORDER BY rows DESC
    ) TO '{OUT_DIR / "diag_zero_distance.csv"}' (HEADER, DELIMITER ',')
""")

print(f"Done! Idempotent diagnostic CSVs written to: {OUT_DIR}")