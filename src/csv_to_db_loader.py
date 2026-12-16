# ============================================================
# BATCH 16 - PYTHON TASK 2
# CSV TO DATABASE INGESTION PIPELINE
# ============================================================
#
# Project:
# Pharmaceutical Commercial Operations Data Loader
#
# Objective:
# Read CSV files, validate them, clean the data,
# remove duplicates, calculate financial values,
# load records into PostgreSQL, maintain audit logs,
# and archive successfully processed files.
#
# ============================================================


# ============================================================
# STEP 1: IMPORT REQUIRED PYTHON LIBRARIES
# ============================================================

import configparser
import logging
import shutil

from pathlib import Path

import pandas as pd

from sqlalchemy import (
    create_engine,
    text,
    bindparam
)


# ============================================================
# STEP 2: DEFINE PROJECT PATHS
# ============================================================

# Locate the project root directory.
# This file is inside the src folder, so parents[1]
# refers to the main project directory.

BASE_DIR = Path(__file__).resolve().parents[1]

CONFIG_FILE = BASE_DIR / "config" / "settings.ini"


# ============================================================
# STEP 3: READ CONFIGURATION FILE
# ============================================================

config = configparser.ConfigParser()

if not CONFIG_FILE.exists():
    raise FileNotFoundError(
        f"Configuration file not found: {CONFIG_FILE}"
    )

config.read(CONFIG_FILE)


# Read PostgreSQL connection details.

DB_HOST = config.get("database", "host")
DB_PORT = config.get("database", "port")
DB_NAME = config.get("database", "dbname")
DB_USER = config.get("database", "user")
DB_PASSWORD = config.get("database", "password")


# Read directory paths.

INCOMING_DIR = BASE_DIR / config.get(
    "paths", "incoming_dir"
)

ARCHIVE_DIR = BASE_DIR / config.get(
    "paths", "archive_dir"
)

REJECTED_DIR = BASE_DIR / config.get(
    "paths", "rejected_dir"
)

SQL_FILE = BASE_DIR / config.get(
    "paths", "sql_init_file"
)

LOG_FILE = BASE_DIR / config.get(
    "paths", "log_file"
)


# Read validation threshold.

MIN_FILE_SIZE_KB = config.getfloat(
    "validation",
    "min_file_size_kb"
)


# ============================================================
# STEP 4: CREATE REQUIRED DIRECTORIES
# ============================================================

for directory in [
    INCOMING_DIR,
    ARCHIVE_DIR,
    REJECTED_DIR,
    LOG_FILE.parent
]:

    directory.mkdir(
        parents=True,
        exist_ok=True
    )


# ============================================================
# STEP 5: CONFIGURE LOGGING
# ============================================================

logger = logging.getLogger("CSV_LOADER")

logger.setLevel(logging.INFO)

logger.handlers.clear()

formatter = logging.Formatter(
    "%(asctime)s | %(levelname)s | %(message)s"
)


# Log output to the terminal.

console_handler = logging.StreamHandler()

console_handler.setFormatter(formatter)


# Log output to the log file.

file_handler = logging.FileHandler(
    LOG_FILE,
    mode="a",
    encoding="utf-8"
)

file_handler.setFormatter(formatter)


logger.addHandler(console_handler)

logger.addHandler(file_handler)


# ============================================================
# STEP 6: CREATE DATABASE CONNECTION
# ============================================================

DATABASE_URL = (
    f"postgresql+psycopg2://"
    f"{DB_USER}:{DB_PASSWORD}"
    f"@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

engine = create_engine(DATABASE_URL)


# ============================================================
# STEP 7: INITIALIZE DATABASE TABLES
# ============================================================

def initialize_database():

    logger.info("Database schema initialization started.")

    if not SQL_FILE.exists():
        raise FileNotFoundError(
            f"SQL file not found: {SQL_FILE}"
        )

    sql_script = SQL_FILE.read_text(
        encoding="utf-8"
    )

    # Execute SQL statements inside a transaction.

    with engine.begin() as conn:

        conn.exec_driver_sql(sql_script)

    logger.info(
        "Database tables created or verified successfully."
    )


# ============================================================
# STEP 8: INSERT AUDIT RECORD
# ============================================================

def insert_audit_record(
    file_name,
    file_size_kb,
    status,
    rows_read,
    rows_loaded,
    remarks
):

    query = text("""
        INSERT INTO csv_load_audit
        (
            file_name,
            file_size_kb,
            status,
            rows_read,
            rows_loaded,
            remarks
        )
        VALUES
        (
            :file_name,
            :file_size_kb,
            :status,
            :rows_read,
            :rows_loaded,
            :remarks
        )
    """)

    with engine.begin() as conn:

        conn.execute(
            query,
            {
                "file_name": file_name,
                "file_size_kb": file_size_kb,
                "status": status,
                "rows_read": rows_read,
                "rows_loaded": rows_loaded,
                "remarks": remarks
            }
        )


# ============================================================
# STEP 9: MOVE REJECTED FILES
# ============================================================

def reject_file(
    file_path,
    file_size_kb,
    remarks
):

    logger.warning(
        "Rejecting file: %s | Reason: %s",
        file_path.name,
        remarks
    )

    # Record rejection in audit table.

    insert_audit_record(
        file_name=file_path.name,
        file_size_kb=file_size_kb,
        status="REJECTED",
        rows_read=0,
        rows_loaded=0,
        remarks=remarks
    )

    # Move the file to rejected directory.

    shutil.move(
        str(file_path),
        str(REJECTED_DIR / file_path.name)
    )

    logger.info(
        "Rejected file moved to: %s",
        REJECTED_DIR
    )


# ============================================================
# STEP 10: PROCESS INDIVIDUAL CSV FILE
# ============================================================

def process_csv_file(file_path):

    logger.info(
        "Processing file: %s",
        file_path.name
    )

    # --------------------------------------------------------
    # PART B - CSV FILE VALIDATION
    # --------------------------------------------------------

    # 10.1 Calculate file size.

    file_size_kb = round(
        file_path.stat().st_size / 1024.0,
        2
    )

    logger.info(
        "File size: %.2f KB",
        file_size_kb
    )

    # 10.2 Minimum file size validation.

    if file_size_kb < MIN_FILE_SIZE_KB:

        reject_file(
            file_path,
            file_size_kb,
            "File size below minimum KB threshold"
        )

        return

    # 10.3 Required column validation.

    required_columns = [
        "order_id",
        "hcp_name",
        "territory",
        "drug_code",
        "vials_qty",
        "unit_price",
        "rebate_pct",
        "order_date",
        "status"
    ]

    try:

        header_df = pd.read_csv(
            file_path,
            nrows=0
        )

        actual_columns = set(
            header_df.columns.str.strip()
        )

        missing_columns = (
            set(required_columns) - actual_columns
        )

        if missing_columns:

            reject_file(
                file_path,
                file_size_kb,
                "Missing required columns: "
                + ", ".join(sorted(missing_columns))
            )

            return

    except Exception as error:

        reject_file(
            file_path,
            file_size_kb,
            f"CSV header validation failed: {error}"
        )

        return

    logger.info(
        "File size and schema validation passed."
    )


    # --------------------------------------------------------
    # PART C - DATA CLEANSING
    # --------------------------------------------------------

    try:

        # 10.4 Read CSV into pandas DataFrame.

        df = pd.read_csv(file_path)

        rows_read = len(df)

        logger.info(
            "Rows read from CSV: %d",
            rows_read
        )


        # 10.5 Normalize string columns.

        string_columns = [
            "order_id",
            "hcp_name",
            "territory",
            "drug_code",
            "status"
        ]

        for column in string_columns:

            df[column] = (
                df[column]
                .astype("string")
                .str.strip()
                .str.upper()
            )

            df[column] = df[column].replace(
                "",
                pd.NA
            )

        logger.info(
            "String normalization completed."
        )


        # 10.6 Validate mandatory fields.

        before_validation = len(df)

        df = df.dropna(
            subset=[
                "order_id",
                "drug_code"
            ]
        )

        rejected_rows = (
            before_validation - len(df)
        )

        logger.info(
            "Rows removed due to missing mandatory fields: %d",
            rejected_rows
        )


        # 10.7 Convert numeric columns.

        df["vials_qty"] = pd.to_numeric(
            df["vials_qty"],
            errors="coerce"
        ).fillna(0).astype("int64")


        df["unit_price"] = pd.to_numeric(
            df["unit_price"],
            errors="coerce"
        ).fillna(0.00)


        df["rebate_pct"] = pd.to_numeric(
            df["rebate_pct"],
            errors="coerce"
        ).fillna(0.00)


        logger.info(
            "Numeric conversion and defaulting completed."
        )


        # 10.8 Parse mixed date formats.

        df["order_date"] = pd.to_datetime(
            df["order_date"],
            format="mixed",
            dayfirst=True,
            errors="coerce"
        ).dt.date


        # Reject records with invalid dates.

        before_date_validation = len(df)

        df = df.dropna(
            subset=["order_date"]
        )

        invalid_dates = (
            before_date_validation - len(df)
        )

        logger.info(
            "Rows removed due to invalid dates: %d",
            invalid_dates
        )


        # 10.9 Remove duplicate orders.

        before_deduplication = len(df)

        df = df.drop_duplicates(
            subset=["order_id"],
            keep="last"
        )

        duplicates_removed = (
            before_deduplication - len(df)
        )

        logger.info(
            "Duplicate rows removed: %d",
            duplicates_removed
        )


        # 10.10 Calculate net amount.

        df["net_amount"] = (
            df["vials_qty"]
            * df["unit_price"]
            * (
                1 - df["rebate_pct"] / 100.0
            )
        ).round(2)


        logger.info(
            "Financial calculations completed."
        )


        # 10.11 Rename status column.

        df = df.rename(
            columns={
                "status": "order_status"
            }
        )


        # Select columns in database order.

        df = df[
            [
                "order_id",
                "hcp_name",
                "territory",
                "drug_code",
                "vials_qty",
                "unit_price",
                "rebate_pct",
                "net_amount",
                "order_date",
                "order_status"
            ]
        ]


        logger.info(
            "Data cleansing and transformation completed."
        )


        # ----------------------------------------------------
        # PART D - DATABASE INGESTION
        # ----------------------------------------------------

        rows_loaded = len(df)

        # 10.12 Start database transaction.

        with engine.begin() as conn:

            if not df.empty:

                order_ids = df["order_id"].tolist()

                # Delete previously loaded matching IDs.

                delete_query = text("""
                    DELETE FROM pharma_clean_orders
                    WHERE order_id IN :order_ids
                """).bindparams(
                    bindparam(
                        "order_ids",
                        expanding=True
                    )
                )

                conn.execute(
                    delete_query,
                    {
                        "order_ids": order_ids
                    }
                )


                # Insert cleaned records.

                df.to_sql(
                    name="pharma_clean_orders",
                    con=conn,
                    if_exists="append",
                    index=False
                )


            # 10.13 Insert audit record.

            audit_query = text("""
                INSERT INTO csv_load_audit
                (
                    file_name,
                    file_size_kb,
                    status,
                    rows_read,
                    rows_loaded,
                    remarks
                )
                VALUES
                (
                    :file_name,
                    :file_size_kb,
                    :status,
                    :rows_read,
                    :rows_loaded,
                    :remarks
                )
            """)

            conn.execute(
                audit_query,
                {
                    "file_name": file_path.name,
                    "file_size_kb": file_size_kb,
                    "status": "SUCCESS",
                    "rows_read": rows_read,
                    "rows_loaded": rows_loaded,
                    "remarks": (
                        "Loaded successfully after "
                        "cleansing and deduplication"
                    )
                }
            )


        logger.info(
            "Database ingestion completed successfully."
        )


        # 10.14 Archive successfully processed file.

        shutil.move(
            str(file_path),
            str(ARCHIVE_DIR / file_path.name)
        )

        logger.info(
            "File archived successfully: %s",
            file_path.name
        )


    except Exception as error:

        logger.exception(
            "Error while processing %s: %s",
            file_path.name,
            error
        )

        # If processing fails, move the file to rejected.

        if file_path.exists():

            insert_audit_record(
                file_name=file_path.name,
                file_size_kb=file_size_kb,
                status="REJECTED",
                rows_read=0,
                rows_loaded=0,
                remarks=f"Processing failed: {error}"
            )

            shutil.move(
                str(file_path),
                str(REJECTED_DIR / file_path.name)
            )


# ============================================================
# STEP 11: MAIN EXECUTION FUNCTION
# ============================================================

def main():

    logger.info(
        "============================================"
    )

    logger.info(
        "PHARMA CSV DATABASE LOADER STARTED"
    )

    logger.info(
        "============================================"
    )

    try:

        # Initialize database tables.

        initialize_database()

        # Find all CSV files in incoming directory.

        csv_files = sorted(
            INCOMING_DIR.glob("*.csv")
        )

        logger.info(
            "Number of incoming CSV files: %d",
            len(csv_files)
        )

        # Process each file independently.

        for file_path in csv_files:

            process_csv_file(file_path)

        logger.info(
            "All incoming CSV files processed."
        )

    except Exception:

        logger.exception(
            "Pipeline execution failed."
        )

        raise

    finally:

        engine.dispose()

        logger.info(
            "Database resources released."
        )

        logger.info(
            "PHARMA CSV DATABASE LOADER COMPLETED."
        )


# ============================================================
# STEP 12: EXECUTE MAIN PROGRAM
# ============================================================

if __name__ == "__main__":

    main()