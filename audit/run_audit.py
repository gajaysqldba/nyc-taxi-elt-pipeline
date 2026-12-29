import duckdb
from pathlib import Path

BASE_DIR = Path(__file__).parent
FILE_2024 = BASE_DIR / "yellow_tripdata_2024-01.parquet"
FILE_2025 = BASE_DIR / "yellow_tripdata_2025-01.parquet"
ZONES_CSV = BASE_DIR / "taxi_zone_lookup.csv"
REPORT_PATH = BASE_DIR.parent / "docs" / "audit-report.md"

con = duckdb.connect()
lines = ["# Source Data Discovery Audit Report\n"]

# 1. Schema Drift (DE-101.2)
lines.append("## 1. Schema Drift (`2024-01` vs `2025-01`)\n")
drift_rows = con.execute(f"""
    WITH s24 AS (SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM '{FILE_2024}')),
         s25 AS (SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM '{FILE_2025}'))
    SELECT
        COALESCE(a.column_name, b.column_name) AS col,
        COALESCE(a.column_type, 'MISSING') AS type_2024,
        COALESCE(b.column_type, 'MISSING') AS type_2025,
        CASE
            WHEN a.column_name IS NULL THEN 'ADDED'
            WHEN b.column_name IS NULL THEN 'DROPPED'
            WHEN a.column_type != b.column_type THEN 'TYPE_CHANGED'
        END AS status
    FROM s24 a FULL OUTER JOIN s25 b ON a.column_name = b.column_name
    WHERE a.column_type IS DISTINCT FROM b.column_type
    ORDER BY status, col
""").fetchall()

if drift_rows:
    lines.append("| Column | 2024-01 Type | 2025-01 Type | Status |")
    lines.append("| :--- | :--- | :--- | :--- |")
    for col, t24, t25, st in drift_rows:
        lines.append(f"| `{col}` | `{t24}` | `{t25}` | **{st}** |")
else:
    lines.append("No schema differences detected.")

# 2. Data Quality Baseline (DE-101.3)
for label, path, yr, mo in [("2024-01", FILE_2024, 2024, 1), ("2025-01", FILE_2025, 2025, 1)]:
    lines.append(f"\n## 2. Data Quality Baseline — `{label}`\n")
    row = con.execute(f"""
        SELECT
            COUNT(*) AS total_rows,
            COUNT(*) - (SELECT COUNT(*) FROM (SELECT DISTINCT * FROM '{path}')) AS exact_dups,
            COUNT(*) FILTER (WHERE passenger_count IS NULL OR passenger_count = 0) AS null_or_zero_pax,
            COUNT(*) FILTER (WHERE trip_distance <= 0) AS zero_or_neg_dist,
            COUNT(*) FILTER (WHERE fare_amount < 0) AS neg_fare,
            COUNT(*) FILTER (WHERE total_amount < 0) AS neg_total,
            COUNT(*) FILTER (WHERE EXTRACT(YEAR FROM tpep_pickup_datetime) != {yr} OR EXTRACT(MONTH FROM tpep_pickup_datetime) != {mo}) AS out_of_month,
            MIN(tpep_pickup_datetime) AS min_ts,
            MAX(tpep_pickup_datetime) AS max_ts
        FROM '{path}'
    """).fetchone()
    metrics = [
        ("Total Rows", f"{row[0]:,}"),
        ("Exact Duplicates", f"{row[1]:,}"),
        ("Null or Zero Passengers", f"{row[2]:,}"),
        ("Zero or Negative Distance", f"{row[3]:,}"),
        ("Negative Fare Amount", f"{row[4]:,}"),
        ("Negative Total Amount", f"{row[5]:,}"),
        ("Out-of-Month Pickups", f"{row[6]:,}"),
        ("Min Pickup Timestamp", str(row[7])),
        ("Max Pickup Timestamp", str(row[8])),
    ]
    lines.append("| Metric | Value |")
    lines.append("| :--- | :--- |")
    for k, v in metrics:
        lines.append(f"| {k} | `{v}` |")

# 3. Reference Integrity
lines.append("\n## 3. Taxi Zone Reference Check (`taxi_zone_lookup.csv`)\n")
total_z, unique_z = con.execute(f"SELECT COUNT(*), COUNT(DISTINCT LocationID) FROM '{ZONES_CSV}'").fetchone()
lines.append(f"- Total zones: `{total_z}` | Unique `LocationID`: `{unique_z}`")

# Write report
REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
REPORT_PATH.write_text("\n".join(lines), encoding="utf-8")
print(f"Audit complete. Report saved to: {REPORT_PATH}")