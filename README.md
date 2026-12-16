# Batch 16 - Pharma CSV Database Loader

## Project Overview

This project implements a CSV-to-PostgreSQL data ingestion pipeline
for pharmaceutical commercial operations.

The system processes hospital pharmacy order records received
from different source systems.

It performs validation, data cleansing, transformation,
deduplication, database loading, audit logging, and file archival.

## Technologies Used

- Python 3.10+
- PostgreSQL
- pgAdmin 4
- pandas
- SQLAlchemy
- psycopg2
- pathlib
- shutil
- logging
- Git
- GitHub

## Project Structure

batch16-pharma-csv-loader/

- config/: Database and runtime configuration
- data/incoming/: Incoming CSV files
- data/archive/: Successfully processed files
- data/rejected/: Invalid or corrupt files
- sql/: Database schema scripts
- logs/: Execution logs
- src/: Main Python application

## Installation

Install the required dependencies:

pip install -r requirements.txt

## Database Configuration

Update config/settings.ini with your PostgreSQL credentials.

## Execution

Run the application from the project root:

python src/csv_to_db_loader.py

## Data Processing Workflow

1. Read configuration settings.
2. Establish PostgreSQL connection.
3. Initialize database tables.
4. Scan incoming CSV files.
5. Validate file size.
6. Validate required columns.
7. Load data using pandas.
8. Normalize string values.
9. Validate mandatory fields.
10. Convert numeric columns.
11. Parse mixed date formats.
12. Remove duplicate orders.
13. Calculate net amount.
14. Load records into PostgreSQL.
15. Insert audit records.
16. Archive successfully processed files.
17. Reject invalid files.

## Database Tables

### pharma_clean_orders

Stores cleaned pharmaceutical order records.

### csv_load_audit

Stores file-processing history and transaction metrics.

## Expected Results

- 5 cleaned order records loaded.
- 1 invalid order removed.
- 1 duplicate order removed.
- 2 CSV files processed.
- 1 file successfully archived.
- 1 corrupt file rejected.

## Version Control

The project uses Git feature branches and GitHub Pull Requests
for version control and code review.