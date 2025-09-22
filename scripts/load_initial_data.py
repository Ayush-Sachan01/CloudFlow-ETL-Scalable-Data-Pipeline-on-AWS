import pandas as pd
from sqlalchemy import create_engine
import os

# --- Configuration ---
# It's better to use environment variables for credentials
DB_USER = os.environ.get("RDS_USER", "your_rds_user")
DB_PASSWORD = os.environ.get("RDS_PASSWORD", "your_rds_password")
DB_HOST = os.environ.get("RDS_HOST", "your_rds_endpoint") # e.g., your-rds-instance.random-chars.region.rds.amazonaws.com
DB_PORT = os.environ.get("RDS_PORT", "5432")
DB_NAME = os.environ.get("RDS_DB_NAME", "postgres")

CSV_FILE_PATH = '../data/sales.csv'
TABLE_NAME = 'sales_data'

def load_data_to_rds():
    """
    Reads sales data from a CSV file and loads it into a PostgreSQL table in AWS RDS.
    """
    try:
        print(f"Reading data from {CSV_FILE_PATH}...")
        # Read the CSV file
        df = pd.read_csv(CSV_FILE_PATH)

        # Clean column names (lowercase, replace spaces/special chars with underscores)
        df.columns = df.columns.str.lower().str.replace(' ', '_').str.replace('-', '_')
        
        print("Column names cleaned.")
        
        # Create a database connection URL
        db_url = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
        
        # Create a SQLAlchemy engine
        engine = create_engine(db_url)
        
        print(f"Connecting to database at {DB_HOST}...")
        # Load the DataFrame into the PostgreSQL table
        df.to_sql(TABLE_NAME, engine, if_exists='replace', index=False)
        
        print(f"Successfully loaded {len(df)} rows into '{TABLE_NAME}' table.")

    except FileNotFoundError:
        print(f"Error: The file {CSV_FILE_PATH} was not found.")
    except Exception as e:
        print(f"An error occurred: {e}")

if __name__ == "__main__":
    # IMPORTANT: Ensure you have set your credentials as environment variables
    # or replace the placeholders in the Configuration section above before running.
    load_data_to_rds()
