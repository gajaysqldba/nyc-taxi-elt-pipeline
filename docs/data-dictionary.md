# Source Data Dictionary — NYC TLC Yellow Taxi & Zone Lookup

**Source Provider:** NYC Taxi & Limousine Commission (TLC)  
**Files Audited:** `yellow_tripdata_2024-01.parquet`, `yellow_tripdata_2025-01.parquet`, `taxi_zone_lookup.csv`  
**Currency / Units:** USD ($) | Miles (`trip_distance`) | Local NYC Time (`America/New_York`)

---

## 1. Yellow Taxi Trip Records (`yellow_tripdata_YYYY-MM.parquet`)

Each row represents a single Yellow Taxi trip record reported by a licensed taxi technology provider (TPEP). **There is no native primary key (`trip_id`).**

| Column Name | Source Type (DuckDB) | Business Definition | Code Values / Notes & Known Quirks |
| :--- | :--- | :--- | :--- |
| `VendorID` | `INTEGER` | TPEP provider that supplied the record. | `1` = Creative Mobile Technologies, LLC (CMT)<br>`2` = VeriFone Inc. (VTS) |
| `tpep_pickup_datetime` | `TIMESTAMP` | Date and time when the meter was engaged. | Local NYC time. Audit found out-of-month outliers (e.g., `2002-12-31` in `2024-01`). |
| `tpep_dropoff_datetime` | `TIMESTAMP` | Date and time when the meter was disengaged. | Used to calculate trip duration in Gold (`fct_trips`). |
| `passenger_count` | `BIGINT` | Number of passengers in the vehicle (driver-entered). | Frequently `NULL` or `0` (`171,627` in `2024-01`; `564,805` in `2025-01`). **Do not drop**—keep & flag! |
| `trip_distance` | `DOUBLE` | Elapsed trip distance in **miles** reported by the taximeter. | Contains `0` or negative values (`60,371` in `2024-01`; `90,893` in `2025-01`). |
| `RatecodeID` | `BIGINT` | Final rate code in effect at the end of the trip. | `1` = Standard rate<br>`2` = JFK<br>`3` = Newark<br>`4` = Nassau or Westchester<br>`5` = Negotiated fare<br>`6` = Group ride<br>`99` / `NULL` = Unknown |
| `store_and_fwd_flag` | `VARCHAR` | Indicates whether the trip record was held in vehicle memory before sending to the vendor (due to no server connection). | `Y` = Store and forward trip<br>`N` = Not a store and forward trip |
| `PULocationID` | `INTEGER` | TLC Taxi Zone where the taximeter was engaged (pickup). | Foreign key → `taxi_zone_lookup.LocationID`. |
| `DOLocationID` | `INTEGER` | TLC Taxi Zone where the taximeter was disengaged (drop-off). | Foreign key → `taxi_zone_lookup.LocationID`. |
| `payment_type` | `BIGINT` | Numeric code signifying how the passenger paid for the trip. | `0` / `NULL` = Flex Fare / Unknown<br>`1` = Credit card<br>`2` = Cash<br>`3` = No charge<br>`4` = Dispute<br>`5` = Unknown<br>`6` = Voided trip |
| `fare_amount` | `DOUBLE` | Time-and-distance fare calculated by the meter (USD). | Negative values represent refunds/adjustments/disputes (`37,448` in `2024-01`; `144,118` in `2025-01`). |
| `extra` | `DOUBLE` | Miscellaneous extras and surcharges (e.g., rush hour and overnight charges). | Typically `$0.50`, `$1.00`, etc. |
| `mta_tax` | `DOUBLE` | `$0.50` MTA tax automatically triggered based on the metered rate in use. | Flat tax per qualifying trip. |
| `tip_amount` | `DOUBLE` | Tip amount (USD). **Automatically populated for credit card tips only.** | **Caveat:** Cash tips are **not** recorded (`0.0` for `payment_type = 2`). |
| `tolls_amount` | `DOUBLE` | Total amount of all tolls paid in the trip (USD). | Bridge/tunnel tolls. |
| `improvement_surcharge` | `DOUBLE` | Improvement surcharge assessed at the flag drop (USD). | Standard fee per trip. |
| `total_amount` | `DOUBLE` | Total amount charged to passengers (USD). | **Does not include cash tips.** Negative values present (`35,504` in `2024-01`; `63,037` in `2025-01`). |
| `congestion_surcharge` | `DOUBLE` | Total NYS congestion surcharge collected in the trip (USD). | Applies to trips in Manhattan south of 96th Street. |
| `Airport_fee` | `DOUBLE` | Fee for pickups at LaGuardia and John F. Kennedy Airports only (USD). | Watch casing across older historical files (`airport_fee` vs `Airport_fee`). |
| `cbd_congestion_fee` | `DOUBLE` | **Added in `2025-01`** — NYC Central Business District Congestion Pricing fee (USD). | **`MISSING` in `2024-01`**. Handle via `ALLOW_FIELD_ADDITION` (Bronze) and `COALESCE(..., 0.0)` (Silver). |

---

## 2. Taxi Zone Lookup (`taxi_zone_lookup.csv`)

Reference dimension mapping numeric location IDs to NYC boroughs and neighborhoods. Audit confirmed **265 rows / 265 unique `LocationID`s**.

| Column Name | Source Type | Business Definition | Notes |
| :--- | :--- | :--- | :--- |
| `LocationID` | `INTEGER` | Unique identifier for each TLC Taxi Zone. | **Primary Key** (`1`–`265`). Unique & non-null. |
| `Borough` | `VARCHAR` | NYC Borough name (`Manhattan`, `Brooklyn`, `Queens`, `Bronx`, `Staten Island`, `EWR`, `Unknown`). | `EWR` = Newark Airport. |
| `Zone` | `VARCHAR` | Specific neighborhood or airport zone name within the borough. | e.g., `JFK Airport`, `Midtown Center`. |
| `service_zone` | `VARCHAR` | TLC service zone classification (`Yellow Zone`, `Boro Zone`, `Airports`, `EWR`). | Useful for filtering airport vs. street-hail analytics. |

---

## 3. Key Analytics Caveats (Interview Talking Points)
1. **Cash Tips Blind Spot:** `tip_amount` and `total_amount` never capture cash tips—any tip-percentage KPI must filter to `payment_type = 1` (Credit Card) or clearly label the metric as *credit card tip %*.
2. **Schema Drift Across Years:** `cbd_congestion_fee` only appears starting in `2025-01`; `2024-01` lacks the column entirely.
3. **High Null Rate on `passenger_count`:** Over **16%** of `2025-01` rows have `NULL` or `0` passengers. Dropping them would silently erase significant valid fare revenue.