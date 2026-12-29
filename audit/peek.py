import duckdb

# Export schema (all columns + data types) for both years
duckdb.sql("""
    COPY (DESCRIBE SELECT * FROM 'yellow_tripdata_2024-01.parquet')
    TO 'schema_2024.csv' (HEADER, DELIMITER ',')
""")
duckdb.sql("""
    COPY (DESCRIBE SELECT * FROM 'yellow_tripdata_2025-01.parquet')
    TO 'schema_2025.csv' (HEADER, DELIMITER ',')
""")

# Export first 20 rows of each Parquet file
duckdb.sql("""
    COPY (SELECT * FROM 'yellow_tripdata_2024-01.parquet' LIMIT 20)
    TO 'sample_2024_20rows.csv' (HEADER, DELIMITER ',')
""")
duckdb.sql("""
    COPY (SELECT * FROM 'yellow_tripdata_2025-01.parquet' LIMIT 20)
    TO 'sample_2025_20rows.csv' (HEADER, DELIMITER ',')
""")

print("Done! Open the generated CSV files in VS Code.")