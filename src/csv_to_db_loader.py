
# Import required libraries
import configparser
import logging
import shutil
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text, URL, bindparam


# Set project directory
BASE_DIR = Path(__file__).resolve().parent.parent

# Read configuration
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

# Create required directories
for folder in [INCOMING_DIR, ARCHIVE_DIR, REJECTED_DIR, LOG_FILE.parent]:
    folder.mkdir(parents=True, exist_ok=True)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)

# Create database connection
db_url = URL.create(
    drivername="postgresql+psycopg2",
    username=DB_CONFIG["user"],
    password=DB_CONFIG["password"],
    host=DB_CONFIG["host"],
    port=DB_CONFIG.getint("port"),
    database=DB_CONFIG["dbname"]
)

engine = create_engine(db_url)

# Required CSV columns
REQUIRED_COLUMNS = [
    "order_id", "hcp_name", "territory", "drug_code",
    "vials_qty", "unit_price", "rebate_pct",
    "order_date", "status"
]


# Insert rejected file details into audit table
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


# Move rejected files to rejected folder
def reject_file(file_path, file_size_kb, remarks):
    record_rejection(file_path.name, file_size_kb, remarks)

    destination = REJECTED_DIR / file_path.name
    shutil.move(str(file_path), str(destination))

    logger.warning(f"Rejected file: {file_path.name} | {remarks}")


# Clean and transform CSV data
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


# Process one CSV file
def process_file(file_path):
    file_size_kb = round(file_path.stat().st_size / 1024, 2)

    logger.info(f"Processing file: {file_path.name}")

    # Validate minimum file size
    if file_size_kb < MIN_FILE_SIZE_KB:
        reject_file(
            file_path,
            file_size_kb,
            "File size below minimum KB threshold"
        )
        return

    try:
        # Validate CSV headers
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

        # Read CSV data
        df = pd.read_csv(file_path)
        rows_read = len(df)

        logger.info(f"Rows read: {rows_read}")

        # Clean the data
        clean_df = clean_data(df)
        rows_loaded = len(clean_df)

        logger.info(f"Rows remaining after cleansing: {rows_loaded}")

        # Load cleaned records and audit details
        with engine.begin() as conn:

            # Delete existing IDs to make the load idempotent
            if not clean_df.empty:
                delete_query = text(
                    "DELETE FROM pharma_clean_orders "
                    "WHERE order_id IN :order_ids"
                ).bindparams(bindparam("order_ids", expanding=True))

                conn.execute(
                    delete_query,
                    {"order_ids": clean_df["order_id"].tolist()}
                )

                # Insert cleaned records
                clean_df.to_sql(
                    name="pharma_clean_orders",
                    con=conn,
                    if_exists="append",
                    index=False
                )

            # Record successful load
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

        # Move successfully processed file to archive
        destination = ARCHIVE_DIR / file_path.name
        shutil.move(str(file_path), str(destination))

        logger.info(
            f"Successfully loaded {rows_loaded} rows "
            f"from {file_path.name}"
        )

    except Exception as error:
        logger.exception(f"Error processing {file_path.name}: {error}")

        # Reject file if processing fails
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


# Main execution
def main():
    try:
        logger.info("CSV-to-Database Loader started")

        # Create database tables using SQL schema
        with engine.begin() as conn:
            schema_sql = SQL_FILE.read_text(encoding="utf-8")
            conn.exec_driver_sql(schema_sql)

        logger.info("Database tables initialized successfully")

        # Find all incoming CSV files
        csv_files = sorted(INCOMING_DIR.glob("*.csv"))

        if not csv_files:
            logger.warning("No CSV files found in incoming directory")
            return

        # Process each CSV file
        for file_path in csv_files:
            process_file(file_path)

        logger.info("CSV-to-Database Loader completed")

    except Exception:
        logger.exception("Loader execution failed")

    finally:
        engine.dispose()
        logger.info("Database connection closed")


if __name__ == "__main__":
    main()
