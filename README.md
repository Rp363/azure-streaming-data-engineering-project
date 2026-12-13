# End-to-End Data Engineering Project – Car Booking Platform

An end-to-end data engineering project demonstrating the integration of historical batch data and real-time streaming events using Azure services and Databricks.

The solution uses Azure Data Factory, Azure Event Hubs, Azure Data Lake Storage Gen2, and Databricks. It follows the Medallion Architecture (Bronze, Silver, and Gold) to ingest, process, transform, and prepare data for analytical consumption.

---

## Architecture Overview

The project uses two independent data ingestion paths that converge in Databricks for processing.

![End-to-End Architecture](architecture/Azure-Car-Booking-Data-Architecture.png)

### High-Level Data Flow

**Historical Batch Ingestion**

GitHub (Historical JSON Files) → Azure Data Factory → ADLS Gen2 → Databricks Bronze

**Real-Time Streaming Ingestion**

Web API → Azure Event Hubs → Databricks Bronze

**Data Processing**

Databricks Bronze → Silver → Gold

---

## Technologies Used

| Category | Technologies |
|---|---|
| Cloud Platform | Microsoft Azure |
| Batch Orchestration | Azure Data Factory (ADF) |
| Streaming Ingestion | Azure Event Hubs |
| Cloud Storage | Azure Data Lake Storage Gen2 |
| Data Processing | Databricks, PySpark, Spark SQL |
| Streaming | Spark Structured Streaming |
| Pipeline Framework | Spark Declarative Pipelines (SDP) |
| Storage Format | Delta Lake |
| Programming | Python, SQL |
| Dynamic SQL | Jinja Templates |
| Data Architecture | Medallion Architecture |
| Data Modelling | Fact and Dimension Tables |
| Change Management | CDC, SCD Type 2 |

---

# 1. Historical Batch Data Ingestion – GitHub to ADLS Gen2

Historical car booking data is provided through JSON files hosted in a GitHub repository.

Azure Data Factory is used to build a parameterized, configuration-driven pipeline that dynamically retrieves and copies multiple files into Azure Data Lake Storage Gen2.

### ADF Pipeline Implementation

![Azure Data Factory Pipeline](architecture/ADF_Pipeline_new.png)

### Key Components

- **HTTP Linked Service:** Establishes connectivity with the GitHub-hosted source files.
- **ADLS Gen2 Linked Service:** Establishes connectivity with the destination storage.
- **Datasets:** Configured for source configuration files, GitHub JSON data, and destination storage.
- **Configuration JSON:** Maintains the list of files to be processed.
- **Lookup Activity:** Reads the configuration file and retrieves the list of source files.
- **ForEach Activity:** Iterates through the retrieved file list.
- **Copy Data Activity:** Dynamically copies JSON files from GitHub into ADLS Gen2.

### Implementation Highlights

- Built a parameterized pipeline using dynamic file names.
- Used Lookup and ForEach activities for metadata-driven execution.
- Configured dynamic source and destination file paths.
- Automated ingestion of multiple historical JSON files.
- Landed historical data in ADLS Gen2 for downstream processing.

---

# 2. Real-Time Streaming Ingestion – Web API to Azure Event Hubs

A Python-based event producer generates simulated real-time car booking events using Python, Faker, and random data generation.

The generated events are published to Azure Event Hubs and consumed directly by Databricks.

### Event Hubs Implementation

- Created an Event Hubs Namespace and Event Hub instance.
- Configured Shared Access Policies for producer and consumer access.
- Used environment variables to manage connection configurations.
- Implemented Python-based event generation and publishing.
- Published events to Azure Event Hubs.
- Configured Databricks to consume events using the Kafka-compatible interface supported by Event Hubs.

### Streaming Flow

Web API → Python Event Producer → Azure Event Hubs → Databricks

The streaming ingestion is independent of the ADF batch pipeline. Real-time events are consumed directly by Databricks.

---

# 3. Databricks – Medallion Architecture

Databricks acts as the central data processing platform, handling both historical batch data and real-time streaming events.

The data is processed through three layers: Bronze, Silver, and Gold.

![Databricks Pipeline](architecture/DB_ETL_Pipeline.png)

## 3.1 Bronze Layer – Data Ingestion

The Bronze layer is responsible for ingesting and retaining data from both batch and streaming sources.

### Historical Data Ingestion

- Accessed historical JSON files stored in ADLS Gen2.
- Generated a Shared Access Signature (SAS) token for accessing the storage container.
- Used Python and Pandas to read JSON files.
- Parameterized file names using Python f-strings.
- Loaded historical datasets into Delta tables within the Databricks catalog.

### Real-Time Streaming Ingestion

- Established a streaming connection to Azure Event Hubs using its Kafka-compatible interface.
- Used Spark Structured Streaming to consume incoming events.
- Read event payloads from the Kafka `value` field.
- Converted binary payloads into strings and parsed JSON data.
- Used Spark Declarative Pipelines (SDP) to define and create streaming tables.
- Configured checkpoint storage using a Databricks volume.

### Historical and Streaming Data Consolidation

- Used the historical booking table schema as a reference.
- Parsed streaming JSON events using the corresponding schema.
- Aligned streaming and historical columns.
- Implemented an append flow to consolidate historical and real-time records into a unified Bronze staging dataset.

The append approach was used because both datasets represented the same business entity and record structure.

## 3.2 Silver Layer – Data Transformation and Enrichment

The Silver layer performs data standardization, schema alignment, enrichment, and business-level transformations.

### Dynamic SQL Generation Using Jinja

Implemented a reusable SQL generation approach using Jinja templates.

- Created configuration-driven mappings for source tables, selected columns, join conditions, and join keys.
- Developed Jinja templates containing reusable SQL logic.
- Used loops and template variables to generate dynamic SQL queries.
- Applied the generated SQL within the Databricks pipeline.

This approach reduced repetitive SQL development and made transformation logic more reusable.

### Streaming Joins

- Enriched booking data using reference and mapping tables.
- Implemented streaming joins as part of the Silver transformation.
- Applied event-time watermarking to manage late-arriving streaming data and stateful processing.
- Created a consolidated, enriched Silver dataset for downstream modelling.

## 3.3 Gold Layer – Dimensional Modelling and CDC

The Gold layer prepares business-ready datasets using dimensional modelling and change data processing.

### Fact and Dimension Tables

- Designed structured fact and dimension datasets.
- Created views to select and prepare the required columns from the Silver layer.
- Implemented streaming tables for the required entities.
- Applied CDC processing to capture and manage incoming data changes.

### Change Data Capture (CDC)

Implemented CDC flows using Spark Declarative Pipelines (SDP) to process changes and maintain target tables.

### Slowly Changing Dimension (SCD)

Implemented SCD Type 2 for location-related data to preserve historical changes.

For example, changes to location attributes such as city are maintained as historical versions rather than simply overwriting previous values.

This enables analytical users to track how dimension attributes change over time.

---

# 4. Key Engineering Concepts Demonstrated

- End-to-end batch and real-time data ingestion.
- Parameterized and metadata-driven Azure Data Factory pipelines.
- Lookup, ForEach, and Copy Data activities.
- Python-based event generation and publishing.
- Azure Event Hubs integration with Databricks.
- Spark Structured Streaming.
- Spark Declarative Pipelines (SDP) for streaming table creation and CDC processing.
- Historical and streaming data consolidation.
- Delta Lake and Medallion Architecture.
- Schema parsing and alignment.
- Dynamic SQL generation using Jinja templates.
- Streaming joins and watermarking.
- Change Data Capture (CDC).
- SCD Type 2 implementation.
- Fact and dimension modelling.

---

## Repository Structure

```text
├── Code/
│   └── Databricks ETL implementation
│
├── Data/
│   └── Historical and sample JSON data
│
├── Eventhub/
│   └── Python event producer and API implementation
│
├── architecture/
│   ├── Azure-Car-Booking-Data-Architecture.png
│   ├── ADF_Pipeline_new.png
│   └── DB_ETL_Pipeline.png
│
└── README.md
