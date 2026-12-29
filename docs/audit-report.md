# Source Data Discovery Audit Report

## 1. Schema Drift (`2024-01` vs `2025-01`)

| Column | 2024-01 Type | 2025-01 Type | Status |
| :--- | :--- | :--- | :--- |
| `cbd_congestion_fee` | `MISSING` | `DOUBLE` | **ADDED** |

## 2. Data Quality Baseline — `2024-01`

| Metric | Value |
| :--- | :--- |
| Total Rows | `2,964,624` |
| Exact Duplicates | `0` |
| Null or Zero Passengers | `171,627` |
| Zero or Negative Distance | `60,371` |
| Negative Fare Amount | `37,448` |
| Negative Total Amount | `35,504` |
| Out-of-Month Pickups | `18` |
| Min Pickup Timestamp | `2002-12-31 22:59:39` |
| Max Pickup Timestamp | `2024-02-01 00:01:15` |

## 2. Data Quality Baseline — `2025-01`

| Metric | Value |
| :--- | :--- |
| Total Rows | `3,475,226` |
| Exact Duplicates | `0` |
| Null or Zero Passengers | `564,805` |
| Zero or Negative Distance | `90,893` |
| Negative Fare Amount | `144,118` |
| Negative Total Amount | `63,037` |
| Out-of-Month Pickups | `22` |
| Min Pickup Timestamp | `2024-12-31 20:47:55` |
| Max Pickup Timestamp | `2025-02-01 00:00:44` |

## 3. Taxi Zone Reference Check (`taxi_zone_lookup.csv`)

- Total zones: `265` | Unique `LocationID`: `265`