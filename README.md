# 🚀 Sensor Data ETL Pipeline

An end-to-end cloud-based ETL pipeline that processes high-frequency manufacturing sensor data using Python, MySQL, Amazon S3, AWS Lambda, and SQLAlchemy.

The pipeline validates, cleans, transforms, enriches, and loads sensor readings into a dimensional data warehouse while automatically processing newly uploaded files through an event-driven AWS architecture.

---

# 📌 Project Overview

Manufacturing plants continuously collect sensor readings from machines for predictive maintenance and operational monitoring.

This project simulates a real-world production ETL pipeline that:

- Extracts raw sensor data
- Cleans and validates records
- Handles missing values
- Removes duplicate readings
- Detects anomalies
- Calculates rolling averages
- Builds aggregate metrics
- Loads data into a MySQL data warehouse
- Automatically processes uploaded files using AWS Lambda

---

# 🏗️ Architecture

```text
                Python Data Generator
                        │
                        ▼
              Raw CSV Files (Machines & Sensors)
                        │
                        ▼
                  Amazon S3 (Raw Bucket)
                        │
               S3 ObjectCreated Event
                        │
                        ▼
                   AWS Lambda Function
                        │
        ┌────────────────────────────────────┐
        │ Validate Data                      │
        │ Remove Invalid Records             │
        │ Handle Missing Values              │
        │ Remove Duplicates                  │
        │ Rolling Average Calculation        │
        │ Anomaly Detection                  │
        │ Aggregate Metrics                  │
        └────────────────────────────────────┘
                        │
                        ▼
             Amazon S3 (Processed Bucket)
                        │
                        ▼
                Local ETL Data Warehouse
                        │
                        ▼
                     MySQL Database
```

---

# 🛠️ Tech Stack

## Programming

- Python 3.12
- Pandas
- NumPy
- SQLAlchemy

## Database

- MySQL

## Cloud

- Amazon S3
- AWS Lambda
- AWS IAM
- CloudWatch
- Boto3

## Development Tools

- PyCharm
- Git
- GitHub

---

# 📂 Project Structure

```text
sensor-data-ETL-pipeline/

│
├── data/
│   └── raw/
│       ├── machines.csv
│       └── sensor_readings.csv
│
├── lambda_app/
│   ├── lambda_function.py
│   ├── lambda_transformations.py
│   ├── local_test.py
│   └── requirements.txt
│
├── reports/
│
├── src/
│   ├── aggregations.py
│   ├── anomaly_detection.py
│   ├── config.py
│   ├── database.py
│   ├── generate_data.py
│   ├── models.py
│   ├── mysql_loader.py
│   ├── s3_manager.py
│   ├── sensor_etl.py
│   ├── transformations.py
│   └── warehouse_builder.py
│
├── main.py
├── requirements.txt
└── README.md
```

---

# ⚙️ ETL Workflow

## Extraction

- Reads machine dimension
- Reads sensor readings
- Validates file structure

---

## Data Validation

Rejects:

- Missing Machine IDs
- Missing Reading IDs
- Missing Sensor Types
- Invalid Timestamps
- Orphan Sensor Records

---

## Data Cleaning

- Removes duplicate machines
- Removes duplicate sensor events
- Handles missing sensor values
- Converts data types

---

## Feature Engineering

Calculates:

- Rolling averages
- Rolling standard deviation
- Z-score based anomaly detection

---

## Aggregation

Generates machine-level metrics:

- Average sensor value
- Maximum sensor value
- Minimum sensor value
- Total readings
- Total anomalies

---

## Loading

Loads processed data into:

- Dimension Table
- Fact Table
- Aggregate Table
- ETL Audit Log

---

# 🗄️ Data Warehouse

### Dimension Table

- dim_machine

### Fact Table

- fact_sensor_reading

### Aggregate Table

- agg_machine_metrics

### Audit Table

- etl_audit_log

---

# ☁️ AWS Components

This project uses:

- Amazon S3
- AWS Lambda
- IAM User
- IAM Policies
- CloudWatch Logs
- S3 Event Notifications

Lambda automatically processes every newly uploaded:

```
sensor_readings.csv
```

---

# 📊 Features

- Modular ETL architecture
- Data validation
- Missing value imputation
- Duplicate detection
- Rolling window calculations
- Statistical anomaly detection
- MySQL data warehouse
- Audit logging
- AWS serverless processing
- Event-driven architecture

---

# ▶️ Running the Project

## Install dependencies

```bash
pip install -r requirements.txt
```

## Configure environment variables

Create a `.env` file with your MySQL and AWS configuration.

## Run the ETL pipeline

```bash
python main.py
```

---

# 📈 Sample Output

The ETL pipeline produces:

- Clean machine dimension
- Clean sensor fact table
- Aggregate metrics
- Data quality reports
- MySQL warehouse tables
- Processed CSV files in Amazon S3

---

# 📚 Skills Demonstrated

- Data Engineering
- ETL Development
- Python
- SQLAlchemy
- MySQL
- Data Warehousing
- AWS S3
- AWS Lambda
- Cloud Computing
- Data Validation
- Data Quality
- Feature Engineering
- Event-Driven Architecture

---

# 👨‍💻 Author

**Ajith Reddy**

GitHub: https://github.com/ajith-2003-svg