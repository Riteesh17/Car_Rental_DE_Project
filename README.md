# Car Rental Data Engineering Project

This project implements an end-to-end Azure data engineering pipeline for car rental sales analytics using Azure Data Factory, Azure SQL Database, Azure Data Lake Storage Gen2, and Databricks (PySpark + Delta Lake).

## Project Scope

The pipeline ingests sales data from CSV files, loads data into a source SQL table, incrementally copies new rows into a bronze layer, transforms data into a silver layer, and builds dimensional/fact tables in a gold layer.
## Power Report Pages
<img width="1917" height="1022" alt="image" src="https://github.com/user-attachments/assets/3386bde5-78f4-4f02-b101-39bb70388381" />
<img width="1917" height="1022" alt="image" src="https://github.com/user-attachments/assets/a9a0b4e3-ddfa-4d10-90b1-5adc59bf18a9" />

## Architecture Summary

1. **Source ingestion (ADF)**  
   `source_prep` pipeline copies `SalesData.csv` from GitHub (raw URL) into Azure SQL table `source_cars_data`.
2. **Incremental ingestion (ADF)**  
   `incremental_data_pipeline` reads watermark values, extracts only new `Date_ID` records, writes parquet data to ADLS bronze (`bronze/rawdata`), and updates watermark table.
3. **Silver transformation (Databricks)**  
   Reads bronze parquet, creates:
   - `model_category` from `Model_ID`
   - `RevPerUnit = Revenue / Units_Sold`  
   Writes transformed parquet to silver (`silver/carsales`).
4. **Gold modeling (Databricks + Delta)**  
   Builds dimensions (`dim_branch`, `dim_dealer`, `dim_model`, `dim_date`) with surrogate keys and SCD Type 1 merge logic, then creates `factsales` by joining silver with all dimensions.

## Repository Structure

```text
motors_group/
├── Input files/                      # Sample full and incremental CSV data
├── Outputfiles/                      # Exported sample output files
├── SQL database.sql                  # Source table, watermark table, and proc
├── DataFactory/
│   ├── Linkedservices/               # HTTP, Azure SQL, ADLS linked services
│   ├── datasets/                     # ds_git, ds_sqlDB, ds_bronze definitions
│   └── Datapipelines/                # source and incremental ADF pipelines
└── DataBricks/
    ├── CarsRental/CarsRental/*.py    # Databricks notebook source (Py files)
    ├── CarsRental - Notebooks/*.html # Exported notebook HTML
    └── *.png                         # Pipeline/job/schema screenshots
```

## Key Data Assets

- **Input files**
  - `motors_group/Input files/SalesData.csv`
  - `motors_group/Input files/IncrementalSales.csv`
- **SQL objects**
  - `source_cars_data`
  - `water_table`
  - `updateWatermarkTable` procedure
- **Databricks notebooks (Python exports)**
  - `db_notebook.py` (catalog/schema setup)
  - `silver_notebook.py` (silver transforms)
  - `gold_dim_branch.py`, `gold_dim_dealer.py`, `gold_dim_model.py`, `gold_dim_date.py`
  - `gold_fact_sales.py`

## How to Use This Repository

This repository is primarily a project artifact repository (ADF JSON, Databricks notebook exports, SQL script, and screenshots).  
To execute end-to-end, deploy the same resources in Azure and import the included pipeline/notebook assets.

### High-level execution order

1. Create SQL objects using `motors_group/SQL database.sql`.
2. Configure Data Factory linked services and datasets from `motors_group/DataFactory`.
3. Run ADF pipeline `source_prep`.
4. Run ADF pipeline `incremental_data_pipeline`.
5. Run Databricks notebooks in this order:
   - `db_notebook`
   - `silver_notebook`
   - dimension notebooks (`gold_dim_*`)
   - `gold_fact_sales`

## Tools & Technologies

- Azure Data Factory
- Azure SQL Database
- Azure Data Lake Storage Gen2 (ABFS)
- Azure Databricks
- PySpark
- Delta Lake

## Notes

- Paths and linked service definitions are configured for an existing Azure setup and should be adapted for your own environment.
- The repository currently does not include automated local build/test scripts.
