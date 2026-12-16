
#########################################################################
#
# Script name: csv_to_db_loader.py
#
# Objective:
# To automate CSV file validation, data cleansing, deduplication,
# and ingestion into a PostgreSQL database using Python.
#
# Created By: Shoumya Bharti
#
# Created Date: 16/12/2026
#
# Modified Date:
#
# Comment:
# This script reads configuration settings, initializes database tables,
# validates incoming CSV files, cleans and transforms data, removes
# duplicate records, calculates net amounts, loads cleaned records into
# PostgreSQL, maintains audit records, and archives processed files.
#
#########################################################################


# Pseudocode:
#
# Step 1: Import the required Python libraries.
# Step 2: Read configuration settings, create directories, and configure logging.
# Step 3: Establish the PostgreSQL database connection and define required columns.
# Step 4: Validate incoming CSV files based on file size and column names.
# Step 5: Clean, transform, and deduplicate the CSV data.
# Step 6: Load cleaned records into PostgreSQL and maintain audit records.
# Step 7: Move rejected and successfully processed files to their respective folders.
# Step 8: Initialize database tables and process all incoming CSV files.
# Step 9: Log execution status and close the database connection.
#
#########################################################################


# STEP 1: Import the required Python libraries.

import configparser
import logging
import shutil
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text, URL, bindparam


# STEP 2: Read configuration settings and define project paths.

# Set project directory
BASE_DIR = Path(__file__).resolve().parent.parent

# Read configuration from settings.ini
config = configparser.ConfigParser()
config.read(BASE_DIR / "config" / "settings.ini")

DB_CONFIG = config["database"]
PATH_CONFIG = config["paths"]
MIN_FILE_SIZE_KB = config.getfloat("validation", "min_file_size_kb")

# Define project paths
INCOMING_DIR = BASE_DIR / PATH_CONFIG["incoming_dir"]
ARCHIVE_DIR = BASE_DIR / PATH_CONFIG["archive_dir"]
REJECTED_DIR = BASE_DIR / PATH_CONFIG["rejected_dir"]
SQL_FILE = BASE_DIR / PATH_CONFIG["sql_init_file"]
LOG_FILE = BASE_DIR / PATH_CONFIG["log_file"]


# STEP 2: Create the required project directories.

for folder in [INCOMING_DIR, ARCHIVE_DIR, REJECTED_DIR, LOG_FILE.parent]:
    folder.mkdir(parents=True, exist_ok=True)


# STEP 2: Configure logging for the console and log file.

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)


# STEP 3: Establish the PostgreSQL database connection.

db_url = URL.create(
    drivername="postgresql+psycopg2",
    username=DB_CONFIG["user"],
    password=DB_CONFIG["password"],
    host=DB_CONFIG["host"],
    port=DB_CONFIG.getint("port"),
    database=DB_CONFIG["dbname"]
)

engine = create_engine(db_url)


# STEP 3: Define the mandatory CSV columns.

REQUIRED_COLUMNS = [
    "order_id", "hcp_name", "territory", "drug_code",
    "vials_qty", "unit_price", "rebate_pct",
    "order_date", "status"
]


# STEP 4: Record rejected file details in the audit table.

def record_rejection(file_name, file_size_kb, remarks):
    with engine.begin() as conn:
        conn.execute(
            text("""
                INSERT INTO csv_load_audit
                (file_name, file_size_kb, status, rows_read, rows_loaded, remarks)
                VALUES (:file_name, :file_size_kb, 'REJECTED', 0, 0, :remarks)
            """),
            {
                "file_name": file_name,
                "file_size_kb": file_size_kb,
                "remarks": remarks
            }
        )


# STEP 7: Move rejected files to the rejected folder.

def reject_file(file_path, file_size_kb, remarks):
    record_rejection(file_path.name, file_size_kb, remarks)

    destination = REJECTED_DIR / file_path.name
    shutil.move(str(file_path), str(destination))

    logger.warning(f"Rejected file: {file_path.name} | {remarks}")


# STEP 5: Clean, transform, and deduplicate CSV data.

def clean_data(df):

    # Strip whitespace and convert text to uppercase
    for column in df.select_dtypes(include=["object", "string"]).columns:
        df[column] = df[column].str.strip().str.upper()

    # Replace empty strings with missing values
    df = df.replace(r"^\s*$", pd.NA, regex=True)

    # Remove rows missing essential identifiers
    df = df.dropna(subset=["order_id", "drug_code"])

    # Convert numeric columns
    df["vials_qty"] = pd.to_numeric(df["vials_qty"], errors="coerce")
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")
    df["rebate_pct"] = pd.to_numeric(
        df["rebate_pct"], errors="coerce"
    ).fillna(0.00)

    # Remove rows with invalid required numeric values
    df = df.dropna(subset=["vials_qty", "unit_price"])
    df = df[
        (df["vials_qty"] > 0) &
        (df["unit_price"] >= 0)
    ]

    # Convert data types
    df["vials_qty"] = df["vials_qty"].astype(int)
    df["unit_price"] = df["unit_price"].astype(float)
    df["rebate_pct"] = df["rebate_pct"].astype(float)

    # Parse mixed date formats
    df["order_date"] = pd.to_datetime(
        df["order_date"],
        format="mixed",
        dayfirst=True,
        errors="coerce"
    ).dt.date

    df = df.dropna(subset=["order_date"])

    # Remove duplicate order IDs, keeping the last occurrence
    df = df.drop_duplicates(subset=["order_id"], keep="last")

    # Calculate net amount after rebate
    df["net_amount"] = (
        df["vials_qty"] *
        df["unit_price"] *
        (1 - df["rebate_pct"] / 100)
    ).round(2)

    # Rename status column
    df = df.rename(columns={"status": "order_status"})

    # Return columns in database order
    return df[
        [
            "order_id", "hcp_name", "territory", "drug_code",
            "vials_qty", "unit_price", "rebate_pct",
            "net_amount", "order_date", "order_status"
        ]
    ]


# STEP 4: Validate and process each incoming CSV file.

def process_file(file_path):

    # Calculate file size in kilobytes
    file_size_kb = round(file_path.stat().st_size / 1024, 2)

    logger.info(f"Processing file: {file_path.name}")

    # STEP 4: Validate minimum file size
    if file_size_kb < MIN_FILE_SIZE_KB:
        reject_file(
            file_path,
            file_size_kb,
            "File size below minimum KB threshold"
        )
        return

    try:
        # STEP 4: Validate required CSV headers
        headers = pd.read_csv(file_path, nrows=0).columns.tolist()

        missing_columns = [
            column for column in REQUIRED_COLUMNS
            if column not in headers
        ]

        if missing_columns:
            reject_file(
                file_path,
                file_size_kb,
                f"Missing required columns: {', '.join(missing_columns)}"
            )
            return

        # STEP 5: Read CSV data and capture initial row count
        df = pd.read_csv(file_path)
        rows_read = len(df)

        logger.info(f"Rows read: {rows_read}")

        # STEP 5: Clean and transform the CSV data
        clean_df = clean_data(df)
        rows_loaded = len(clean_df)

        logger.info(f"Rows remaining after cleansing: {rows_loaded}")


        # STEP 6: Load cleaned records and audit details into PostgreSQL
        with engine.begin() as conn:

            # STEP 6: Delete existing IDs to ensure idempotent loading
            if not clean_df.empty:
                delete_query = text(
                    "DELETE FROM pharma_clean_orders "
                    "WHERE order_id IN :order_ids"
                ).bindparams(bindparam("order_ids", expanding=True))

                conn.execute(
                    delete_query,
                    {"order_ids": clean_df["order_id"].tolist()}
                )

                # STEP 6: Insert cleaned records into the target table
                clean_df.to_sql(
                    name="pharma_clean_orders",
                    con=conn,
                    if_exists="append",
                    index=False
                )

            # STEP 6: Record successful ingestion details in the audit table
            conn.execute(
                text("""
                    INSERT INTO csv_load_audit
                    (file_name, file_size_kb, status,
                     rows_read, rows_loaded, remarks)
                    VALUES
                    (:file_name, :file_size_kb, 'SUCCESS',
                     :rows_read, :rows_loaded, :remarks)
                """),
                {
                    "file_name": file_path.name,
                    "file_size_kb": file_size_kb,
                    "rows_read": rows_read,
                    "rows_loaded": rows_loaded,
                    "remarks": (
                        "Loaded successfully after cleansing "
                        "and deduplication"
                    )
                }
            )


        # STEP 7: Move successfully processed files to the archive folder
        destination = ARCHIVE_DIR / file_path.name
        shutil.move(str(file_path), str(destination))

        logger.info(
            f"Successfully loaded {rows_loaded} rows "
            f"from {file_path.name}"
        )

    except Exception as error:
        logger.exception(f"Error processing {file_path.name}: {error}")

        # STEP 7: Reject files if processing fails
        if file_path.exists():
            try:
                reject_file(
                    file_path,
                    file_size_kb,
                    f"Processing error: {str(error)}"
                )
            except Exception:
                logger.exception(
                    f"Could not move or audit {file_path.name}"
                )


# STEP 8: Initialize database tables and process incoming CSV files.

def main():
    try:
        logger.info("CSV-to-Database Loader started")

        # STEP 8: Create database tables using the SQL schema
        with engine.begin() as conn:
            schema_sql = SQL_FILE.read_text(encoding="utf-8")
            conn.exec_driver_sql(schema_sql)

        logger.info("Database tables initialized successfully")

        # STEP 8: Find all incoming CSV files
        csv_files = sorted(INCOMING_DIR.glob("*.csv"))

        if not csv_files:
            logger.warning("No CSV files found in incoming directory")
            return

        # STEP 8: Process each incoming CSV file
        for file_path in csv_files:
            process_file(file_path)

        logger.info("CSV-to-Database Loader completed")

    except Exception:
        logger.exception("Loader execution failed")

    finally:
        # STEP 9: Release database resources and close the connection
        engine.dispose()
        logger.info("Database connection closed")


if __name__ == "__main__":
    main()
