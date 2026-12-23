
#####################################################################
# Script_name: validate_clean_transform.py
#
# Objective:
# This script validates incoming pharmacy order CSV files, cleans
# and transforms valid records, identifies duplicate records,
# quarantines invalid orders, calculates revenue metrics, loads
# clean records into PostgreSQL, and archives processed files.
#
# Created by: Abhijith Shibu
#
# Created on: 23-12-2026
#####################################################################


#####################################################################
# PART A: CONFIGURATION, LOGGING & TABLE INITIALIZATION
#####################################################################


# Import required libraries

import pandas as pd
import logging
import configparser
import shutil

from pathlib import Path
from datetime import datetime
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


# Define the project root directory

BASE_DIR = Path(__file__).resolve().parent.parent

CONFIG_FILE = BASE_DIR / "config" / "settings.ini"


# Read configuration settings

config = configparser.ConfigParser()
config.read(CONFIG_FILE)

if not config.sections():
    raise FileNotFoundError(
        "Configuration file not found or empty."
    )


# Read database configuration

DB_CONFIG = config["database"]


# Read directory and file paths

PATH_CONFIG = config["paths"]

incoming_dir = BASE_DIR / PATH_CONFIG["incoming_dir"]
archive_dir = BASE_DIR / PATH_CONFIG["archive_dir"]
rejected_dir = BASE_DIR / PATH_CONFIG["rejected_dir"]
quarantine_csv = BASE_DIR / PATH_CONFIG["quarantine_csv"]
sql_file = BASE_DIR / PATH_CONFIG["sql_init_file"]
log_file = BASE_DIR / PATH_CONFIG["log_file"]


# Read validation parameters

VALIDATION_CONFIG = config["validation"]

min_file_size = VALIDATION_CONFIG.getint(
    "min_file_size_bytes"
)

max_rebate = VALIDATION_CONFIG.getfloat(
    "max_rebate_pct"
)

required_columns = [
    column.strip()
    for column in VALIDATION_CONFIG["required_columns"].split(",")
]


# Create required directories

for directory in [
    incoming_dir,
    archive_dir,
    rejected_dir,
    quarantine_csv.parent,
    log_file.parent
]:
    directory.mkdir(parents=True, exist_ok=True)


# Configure console and file logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(log_file, mode="a")
    ],
    force=True
)

logger = logging.getLogger(__name__)


# Record script starting date and time

SCRIPT_NAME = "validate_clean_transform.py"

start_time = datetime.now()

logger.info(
    "%s started at %s",
    SCRIPT_NAME,
    start_time.strftime("%d-%m-%Y %H:%M:%S")
)


# Create database connection

def create_database_engine():

    # Check for an optional database connection URL

    connection_url = DB_CONFIG.get(
        "connection_url",
        fallback=""
    ).strip()

    if connection_url:

        engine = create_engine(connection_url)

    else:

        # Configure PostgreSQL connection

        database_url = URL.create(
            drivername="postgresql+psycopg2",
            username=DB_CONFIG["user"],
            password=DB_CONFIG["password"],
            host=DB_CONFIG["host"],
            port=DB_CONFIG.getint("port"),
            database=DB_CONFIG["dbname"]
        )

        engine = create_engine(database_url)

    logger.info("Database engine initialized successfully.")

    return engine


# Initialize the staging table

def initialize_database(engine):

    logger.info("STEP 1: Initializing database table.")

    # Read the SQL initialization file

    with open(sql_file, "r") as sql_script:
        sql_query = sql_script.read()

    # Execute the SQL statement

    with engine.begin() as connection:
        connection.execute(text(sql_query))

    logger.info(
        "Table stg_clean_pharmacy_orders verified successfully."
    )


#####################################################################
# PART B: FILE-LEVEL VALIDATION GATE
#####################################################################


# Validate incoming CSV files before reading complete records

def validate_file(file_path):

    logger.info(
        "STEP 2: Validating incoming file: %s",
        file_path.name
    )

    # Check minimum file size

    file_size = file_path.stat().st_size

    if file_size < min_file_size:

        return False, (
            f"Undersized file: {file_size} bytes "
            f"is below the minimum of {min_file_size} bytes."
        )

    # Read only the CSV header

    try:

        headers = pd.read_csv(
            file_path,
            nrows=0
        ).columns.tolist()

    except Exception as error:

        return False, f"Header reading failed: {error}"

    # Identify missing mandatory columns

    missing_columns = [
        column
        for column in required_columns
        if column not in headers
    ]

    if missing_columns:

        return False, (
            f"Missing required columns: {missing_columns}"
        )

    logger.info(
        "File validation passed: %s",
        file_path.name
    )

    return True, "File validation successful."


# Move rejected or processed files to the appropriate directory

def move_file(file_path, destination_dir):

    destination = destination_dir / file_path.name

    # Avoid overwriting an existing file

    if destination.exists():

        timestamp = datetime.now().strftime(
            "%Y%m%d_%H%M%S"
        )

        destination = destination_dir / (
            f"{file_path.stem}_{timestamp}{file_path.suffix}"
        )

    shutil.move(
        str(file_path),
        str(destination)
    )

    logger.info(
        "File moved successfully: %s",
        destination
    )


#####################################################################
# PART C: DATA CLEANSING & TRANSFORMATION
#####################################################################


# Clean and standardize incoming pharmacy order records

def clean_transform_data(df):

    logger.info(
        "STEP 3: Cleaning and transforming records."
    )

    # Standardize text columns by trimming and converting to uppercase

    text_columns = [
        "order_id",
        "drug_code",
        "hcp_name",
        "territory",
        "order_status"
    ]

    for column in text_columns:

        df[column] = (
            df[column]
            .astype("string")
            .str.strip()
            .str.upper()
        )

    # Replace missing or empty rebate values with zero

    df["rebate_pct"] = (
        df["rebate_pct"]
        .replace(r"^\s*$", pd.NA, regex=True)
        .fillna(0.00)
    )

    # Convert numerical columns into the required data types

    df["vials_qty"] = pd.to_numeric(
        df["vials_qty"],
        errors="raise"
    ).astype("int64")

    df["unit_price_usd"] = pd.to_numeric(
        df["unit_price_usd"],
        errors="raise"
    ).astype("float64")

    df["rebate_pct"] = pd.to_numeric(
        df["rebate_pct"],
        errors="raise"
    ).astype("float64")

    # Convert mixed date formats into standard date format

    df["order_date"] = pd.to_datetime(
        df["order_date"],
        dayfirst=True,
        format="mixed",
        errors="raise"
    ).dt.date

    # Identify duplicate order IDs and retain the latest record

    duplicate_count = df.duplicated(
        subset=["order_id"],
        keep="last"
    ).sum()

    df = df.drop_duplicates(
        subset=["order_id"],
        keep="last"
    ).copy()

    logger.info(
        "Duplicate records dropped: %d",
        duplicate_count
    )

    return df, int(duplicate_count)


#####################################################################
# PART D: ROW-LEVEL QUARANTINE RULES
#####################################################################


# Identify records that violate business validation rules

def quarantine_invalid_records(df):

    logger.info(
        "STEP 4: Applying business validation rules."
    )

    # Check for invalid vial quantities

    mask_qty = df["vials_qty"] <= 0

    # Check for rebates outside the permitted range

    mask_rebate = (
        (df["rebate_pct"] < 0) |
        (df["rebate_pct"] > max_rebate)
    )

    # Assign rejection reasons to invalid records

    df["rejection_reason"] = ""

    df.loc[
        mask_qty,
        "rejection_reason"
    ] = "INVALID_QTY"

    df.loc[
        mask_rebate,
        "rejection_reason"
    ] = df.loc[
        mask_rebate,
        "rejection_reason"
    ].apply(
        lambda reason:
        f"{reason}, REBATE_OUT_OF_RANGE"
        if reason else "REBATE_OUT_OF_RANGE"
    )

    # Separate invalid records from valid records

    invalid_mask = mask_qty | mask_rebate

    quarantined_df = df.loc[
        invalid_mask
    ].copy()

    valid_df = df.loc[
        ~invalid_mask
    ].drop(
        columns=["rejection_reason"]
    ).copy()

    logger.warning(
        "Records sent to quarantine: %d",
        len(quarantined_df)
    )

    logger.info(
        "Valid records after business validation: %d",
        len(valid_df)
    )

    return valid_df, quarantined_df


# Exclude cancelled orders from database persistence

def filter_cancelled_orders(df):

    logger.info(
        "STEP 5: Filtering cancelled orders."
    )

    # Identify cancelled orders

    cancelled_mask = (
        df["order_status"] == "CANCELLED"
    )

    cancelled_count = int(
        cancelled_mask.sum()
    )

    # Retain only non-cancelled orders

    valid_df = df.loc[
        ~cancelled_mask
    ].copy()

    logger.info(
        "Cancelled orders filtered: %d",
        cancelled_count
    )

    return valid_df, cancelled_count


#####################################################################
# PART E: DERIVED METRICS, DATABASE LOAD, ARCHIVING & RECONCILIATION
#####################################################################


# Calculate gross and net commercial revenue

def calculate_revenue(df):

    logger.info(
        "STEP 6: Calculating commercial revenue metrics."
    )

    # Calculate gross revenue before rebate

    df["gross_amount_usd"] = (
        df["vials_qty"] *
        df["unit_price_usd"]
    ).round(2)

    # Calculate net revenue after applying rebate

    df["net_amount_usd"] = (
        df["gross_amount_usd"] *
        (1 - df["rebate_pct"] / 100)
    ).round(2)

    logger.info(
        "Gross and net revenue calculated successfully."
    )

    return df


# Save invalid records into the quarantine CSV file

def save_quarantine(df):

    logger.info(
        "STEP 7: Saving quarantined records."
    )

    # Write rejected records into the output file

    df.to_csv(
        quarantine_csv,
        index=False
    )

    logger.info(
        "%d quarantined records saved to %s.",
        len(df),
        quarantine_csv
    )


# Load clean records into the database

def load_to_database(df, engine):

    logger.info(
        "STEP 8: Loading clean records into database."
    )

    # Perform database operations within a transaction

    with engine.begin() as connection:

        # Clear previous staging records

        if engine.dialect.name == "sqlite":

            connection.execute(
                text(
                    "DELETE FROM stg_clean_pharmacy_orders"
                )
            )

        else:

            connection.execute(
                text(
                    "TRUNCATE TABLE stg_clean_pharmacy_orders"
                )
            )

        # Insert clean records into the staging table

        if not df.empty:

            df.to_sql(
                name="stg_clean_pharmacy_orders",
                con=connection,
                if_exists="append",
                index=False
            )

    logger.info(
        "%d clean records loaded into database.",
        len(df)
    )

    return len(df)


# Perform batch reconciliation to verify record counts

def reconciliation_audit(
    source_rows,
    loaded_rows,
    quarantined_rows,
    duplicate_rows,
    cancelled_rows
):

    logger.info(
        "STEP 9: Performing reconciliation audit."
    )

    # Calculate total accounted records

    total_accounted = (
        loaded_rows +
        quarantined_rows +
        duplicate_rows +
        cancelled_rows
    )

    logger.info("-------------------------------------------")
    logger.info("RECONCILIATION SUMMARY")
    logger.info("-------------------------------------------")

    logger.info(
        "Source rows processed: %d",
        source_rows
    )

    logger.info(
        "Clean rows loaded: %d",
        loaded_rows
    )

    logger.info(
        "Quarantined rows: %d",
        quarantined_rows
    )

    logger.info(
        "Duplicate rows dropped: %d",
        duplicate_rows
    )

    logger.info(
        "Cancelled rows filtered: %d",
        cancelled_rows
    )

    logger.info(
        "Total accounted rows: %d",
        total_accounted
    )

    # Verify the mathematical reconciliation

    if source_rows == total_accounted:

        logger.info(
            "RECONCILIATION PASSED: %d = %d + %d + %d + %d",
            source_rows,
            loaded_rows,
            quarantined_rows,
            duplicate_rows,
            cancelled_rows
        )

    else:

        logger.error(
            "RECONCILIATION FAILED: Row counts do not match."
        )

        raise ValueError(
            "Row reconciliation mismatch detected."
        )

    logger.info("-------------------------------------------")


# Execute the complete validation and transformation workflow

def main():

    logger.info(
        "Starting validation and transformation process."
    )

    # Initialize the database connection and staging table

    engine = create_database_engine()

    try:

        initialize_database(engine)

        # Initialize batch reconciliation counters

        total_source_rows = 0
        total_duplicate_rows = 0
        total_cancelled_rows = 0

        valid_dataframes = []
        quarantine_dataframes = []
        processed_files = []

        # Discover incoming CSV files

        incoming_files = sorted(
            incoming_dir.glob("*.csv")
        )

        logger.info(
            "Incoming CSV files discovered: %d",
            len(incoming_files)
        )

        # Process each incoming file

        for file_path in incoming_files:

            # Apply the file-level validation gate

            file_valid, reason = validate_file(
                file_path
            )

            if not file_valid:

                logger.warning(
                    "File rejected: %s | Reason: %s",
                    file_path.name,
                    reason
                )

                move_file(
                    file_path,
                    rejected_dir
                )

                continue

            try:

                # Read the complete CSV payload

                df = pd.read_csv(
                    file_path,
                    dtype={
                        "order_id": "string",
                        "drug_code": "string",
                        "hcp_name": "string",
                        "territory": "string",
                        "order_status": "string"
                    }
                )

                source_count = len(df)

                # Clean and transform the records

                df, duplicate_count = clean_transform_data(df)

                total_source_rows += source_count
                total_duplicate_rows += duplicate_count

                # Apply business validation rules

                valid_df, quarantined_df = (
                    quarantine_invalid_records(df)
                )

                quarantine_dataframes.append(
                    quarantined_df
                )

                # Filter cancelled orders

                valid_df, cancelled_count = (
                    filter_cancelled_orders(valid_df)
                )

                total_cancelled_rows += cancelled_count

                # Calculate commercial revenue

                valid_df = calculate_revenue(
                    valid_df
                )

                valid_dataframes.append(
                    valid_df
                )

                # Mark the successfully processed file

                processed_files.append(
                    file_path
                )

            except Exception as error:

                logger.exception(
                    "File processing failed: %s | Reason: %s",
                    file_path.name,
                    error
                )

                # Route failed files to the rejected directory

                move_file(
                    file_path,
                    rejected_dir
                )

        # Combine clean records from all processed files

        if valid_dataframes:

            final_df = pd.concat(
                valid_dataframes,
                ignore_index=True
            )

        else:

            final_df = pd.DataFrame(
                columns=[
                    "order_id",
                    "drug_code",
                    "hcp_name",
                    "territory",
                    "vials_qty",
                    "unit_price_usd",
                    "rebate_pct",
                    "gross_amount_usd",
                    "net_amount_usd",
                    "order_date",
                    "order_status"
                ]
            )

        # Combine quarantined records from all processed files

        if quarantine_dataframes:

            final_quarantine_df = pd.concat(
                quarantine_dataframes,
                ignore_index=True
            )

        else:

            final_quarantine_df = pd.DataFrame(
                columns=required_columns + [
                    "rejection_reason"
                ]
            )

        # Save the quarantine output

        save_quarantine(
            final_quarantine_df
        )

        # Load valid records into the staging table

        loaded_count = load_to_database(
            final_df,
            engine
        )

        # Archive successfully processed input files

        logger.info(
            "STEP 10: Archiving processed files."
        )

        for file_path in processed_files:

            move_file(
                file_path,
                archive_dir
            )

        logger.info(
            "Successfully archived files: %d",
            len(processed_files)
        )

        # Verify batch reconciliation totals

        reconciliation_audit(
            total_source_rows,
            loaded_count,
            len(final_quarantine_df),
            total_duplicate_rows,
            total_cancelled_rows
        )

        logger.info(
            "Main execution completed successfully."
        )

    finally:

        # Close the database connection resources

        engine.dispose()

        logger.info(
            "Database engine disposed successfully."
        )


# Run the script and record its completion time

if __name__ == "__main__":

    try:

        main()

    except Exception:

        logger.exception(
            "Script execution failed."
        )

        raise

    finally:

        end_time = datetime.now()

        logger.info(
            "%s completed at %s",
            SCRIPT_NAME,
            end_time.strftime("%d-%m-%Y %H:%M:%S")
        )

        logging.shutdown()
