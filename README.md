# Gym Check-ins ETL Pipeline

An end-to-end ETL pipeline that extracts raw gym check-in data, cleans and 
transforms it using Pandas, and loads the results into Snowflake — fully 
automated and orchestrated with Apache Airflow.

## Overview

This project simulates a real-world data engineering workflow: messy raw 
data gets extracted, cleaned, enriched, aggregated, and loaded into a 
data warehouse — with the entire pipeline automated end-to-end.

**Pipeline flow:**
```
CSV (raw, messy data)
    → Extract (Pandas)
    → Transform (cleaning + feature engineering + aggregation)
    → Load (Snowflake, via Airflow)
```

## Tools Used

- **Apache Airflow** — orchestration (DAG scheduling, task dependencies, XCom)
- **Pandas** — data cleaning and transformation
- **Snowflake** — data warehouse (destination)
- **Docker** — containerized Airflow environment (CeleryExecutor)

## Dataset

A synthetic gym check-ins dataset (~215 rows) intentionally generated with 
realistic data quality issues:
- Missing member names
- Missing and negative (invalid) workout durations
- Duplicate rows

**Columns:** `checkin_id`, `member_name`, `branch`, `workout_type`, 
`duration_minutes`, `trainer_assigned`, `checkin_date`

## Pipeline Steps

### 1. Extract
Reads the raw CSV into a Pandas DataFrame and passes it to the next task 
via Airflow XCom.

### 2. Transform
- Fills missing member names with `"Unknown"`
- Removes duplicate rows
- Removes invalid (negative) duration values; fills missing durations 
  with the column average
- **Feature engineering:** adds an `intensity_level` column 
  (Low / Medium / High) based on workout duration
- **Aggregation:** groups by branch to produce a summary table 
  (total check-ins, average duration per branch)
- Pushes both the cleaned dataset and the summary table to XCom

### 3. Load
Uses `SnowflakeHook` to insert:
- Cleaned individual records → `gym_checkins_clean`
- Branch-level summary → `branch_summary`

## Orchestration

A single Airflow DAG (`gym_pipeline_dag`) chains all three tasks:

```python
extract_task >> transform_task >> load_task
```

Data flows between tasks using XCom — including passing two separate 
outputs (cleaned data + summary) from a single transform task using 
XCom keys.

## Output Tables (Snowflake)

**`gym_checkins_clean`** — cleaned, row-level data with intensity classification

**`branch_summary`** — aggregated stats per branch:

| branch | total_checkins | avg_duration |
|---|---|---|
| Bahria Town | 51 | 59.5 |
| DHA | 45 | 57.2 |
| F-10 | 54 | 58.3 |
| I-8 | 39 | 53.4 |

## Key Concepts Demonstrated

- Airflow DAG design and task orchestration
- Cross-task communication via XCom (including multiple keyed XComs)
- Data cleaning: handling missing values, duplicates, and invalid data
- Feature engineering with `.apply()`
- Aggregation with `.groupby().agg()`
- Loading data into a cloud data warehouse programmatically
