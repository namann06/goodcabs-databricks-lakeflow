# Goodcabs Transportation Data Engineering Pipeline

[![Databricks](https://img.shields.io/badge/Platform-Databricks-FF3600?logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Apache Spark](https://img.shields.io/badge/Engine-Apache%20Spark-E25A28?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Storage-Delta%20Lake-00ADD8?logo=delta-lake&logoColor=white)](https://delta.io/)
[![AWS S3](https://img.shields.io/badge/Storage-AWS%20S3-569A31?logo=amazons3&logoColor=white)](https://aws.amazon.com/s3/)

An end-to-end data pipeline built for **Goodcabs**, a taxi service company operating in tier-2 cities across India. This pipeline ingests, cleans, validates, and models transportation data using a **Medallion Architecture** (Bronze -> Silver -> Gold). 

The pipeline is implemented using the latest **Databricks Lakeflow (Spark Declarative Pipelines - SDP)** Python decorators and SQL views to build a robust, scalable, and incrementally-loaded lakehouse.

---

## 🏗️ Architecture & Pipeline Flow

The pipeline ingests raw passenger and trip data from Amazon S3, processes it through successive refinement layers, and exposes analytical views for business intelligence tools.

![Architecture Diagram](docs/architecture.png)

### 🗂️ Medallion Layers

#### 🥉 Bronze Layer (Ingestion)
*   **Source Data**: Ingests raw CSV files from cloud object storage (`s3://goodcabs/data-store/`).
*   **Ingestion Engine**: Utilizes **Databricks Auto Loader** (`cloudFiles`) to dynamically discover and stream new files incrementally.
*   **Files**:
    *   [city.py]: Reads city reference CSVs, adding schema safety and file ingest metadata.
    *   [trips.py]: Reads streaming trip files, cleans column headers containing special characters (e.g., renaming `distance_travelled(km)` to `distance_travelled_km`), and preserves corrupt records.

#### 🥈 Silver Layer (Cleaning & CDC)
*   **Data Quality Expectations**: Enforces constraints and rules on the incoming bronze stream using SDP Expectation decorators.
*   **Change Data Capture (CDC)**: Automates updates and handles duplicates by running an **SCD Type 1 merge** flow on the unique `trip_id` primary key.
*   **Files**:
    *   [city.py]: Standardizes city metadata.
    *   [calendar.py]: Generates a custom date dimension table with calendar attributes, weekend indicators, and Indian national holidays (Republic Day, Independence Day, Gandhi Jayanti).
    *   [trips.py]: 
        *   Staging view filters and verifies constraints: `valid_date` (year >= 2020), `valid_driver_rating` (1–10), and `valid_passenger_rating` (1–10).
        *   Standardizes categorizations (e.g., lowercasing passenger types) and maps data types.
        *   Applies a streaming CDC flow (`dp.create_auto_cdc_flow`) using `trip_id` as key and sorting by `silver_processed_timestamp`.

#### 🥇 Gold Layer (Modeling & Insights)
*   **Data Modeling**: Denormalizes dimension and fact tables into a consolidated analytical layer for low-latency BI queries.
*   **Regional Segmentations**: Generates separate, pre-filtered views for regional managers in specific operational cities.
*   **Files**:
    *   [trips_gold.sql]: Joins the `trips` fact table with `city` and `calendar` dimensions to form the final analytical `fact_trips` table.
    *   **City-Specific SQL Views**: Sub-divided SQL views (e.g., `trips_jaipur.sql`, `trips_kochi.sql`, etc.) that query the master fact table filtered by individual city codes (e.g., `KL01` for Kochi, `RJ01` for Jaipur) to support regional dashboard isolation.

---

## 🛠️ Technology Stack & Key Features

*   **Lakeflow Spark Declarative Pipelines (SDP)**: Utilizes Spark 4.1+'s declarative framework (`from pyspark import pipelines as dp`) to build structured, self-orchestrating data DAGs.
*   **Databricks Auto Loader**: Automates ingestion of high-volume CSV files from AWS S3, supporting schema evolution and rescue mapping.
*   **Delta Lake & Unity Catalog**: Provides ACID transaction guarantees, schema validation, Delta Change Data Feed (CDF), and automated table optimizations (`delta.autoOptimize`).
*   **Data Quality Gates**: Employs declarative expectations to prevent corrupt data from propagating into downstream reporting tables.
*   **Slowly Changing Dimensions (SCD Type 1)**: Employs built-in CDC flow structures to keep the `trips` records up to date.

---

## 📂 Project Structure

```directory
project-de-transportation-goodcabs/
├── data/                       # Sample datasets for local reference / S3 upload
│   ├── city/                   # City identifiers and reference tables
│   └── trips/
│       ├── Full Load/          # Initial bootstrap trip records (CSV format)
│       └── Incremental Load/   # Incremental day-by-day CSV loads for testing CDC
├── docs/                       # Architecture diagrams and design documentations
│   └── architecture.png
├── pipelines/                  # Spark Declarative Pipelines source code
│   ├── bronze/                 # Raw ingestion scripts
│   ├── silver/                 # Transformation, cleansing, and CDC merge logic
│   ├── gold/                   # Analytical SQL models and regional views
│   └── project_setup.ipynb     # Initial catalog, schema, and widget configurations
└── .gitignore                  # Git exclusions for checkpoints, cache, and IDE files
```

---

## 🚀 Setting Up & Deploying on Databricks

Follow these steps to deploy and run the pipeline on your Databricks cluster:

### Step 1: Clone the Repo & Configure Unity Catalog
1. Import the project code into your Databricks Workspace (Workspace > Repos > Add Repo).
2. Open and run the [project_setup.ipynb](file:///c:/Users/KIIT0001/Downloads/project_assets/project-de-transportation-goodcabs/pipelines/project_setup.ipynb) notebook.
3. This setup script will create a Unity Catalog named `transportation` and initialize the standard schema layers:
   *   `transportation.bronze`
   *   `transportation.silver`
   *   `transportation.gold`

### Step 2: Set Up the Lakeflow Pipeline
1. Navigate to **Delta Live Tables** / **Pipelines** in your Databricks console and click **Create Pipeline**.
2. Set the **Pipeline Name** (e.g., `Goodcabs-Transportation-Pipeline`).
3. Under **Source Code**, select the following paths from the workspace:
   *   `pipelines/bronze/city.py`
   *   `pipelines/bronze/trips.py`
   *   `pipelines/silver/calendar.py`
   *   `pipelines/silver/city.py`
   *   `pipelines/silver/trips.py`
   *   `pipelines/gold/trips_gold.sql`
   *   *(Optional)* Select folder `pipelines/gold/` to load all city-specific reporting views.
4. Set **Destination** to **Unity Catalog** and choose the `transportation` catalog created in Step 1.
5. Under **Configuration**, click **Add setting** to supply environment configurations:
   *   `start_date`: `2025-01-01` (Start of calendar dimension)
   *   `end_date`: `2025-12-31` (End of calendar dimension)
6. Choose the **Cluster mode** and select the runtime version supporting Lakeflow Pipelines (Databricks Runtime 15.4 LTS or higher / Spark 4.1+).
7. Save and click **Start** to run the pipeline!
