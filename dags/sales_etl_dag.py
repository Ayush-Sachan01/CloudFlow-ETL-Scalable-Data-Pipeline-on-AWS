from airflow.models.dag import DAG
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

from datetime import datetime, timedelta
import io
import os

# Import the transformation function from the script
# Airflow will add the 'scripts' directory to the python path
from transform import transform_sales_data

# --- Read Configuration from Environment Variables ---
S3_BUCKET_NAME = os.environ.get("S3_BUCKET_NAME", "your-default-s3-bucket")
AWS_ACCOUNT_ID = os.environ.get("AWS_ACCOUNT_ID", "your-aws-account-id")
EC2_IAM_ROLE_NAME = os.environ.get("EC2_IAM_ROLE_NAME", "your-ec2-iam-role-name")

# Construct the full IAM Role ARN
REDSHIFT_IAM_ROLE_ARN = f"arn:aws:iam::{AWS_ACCOUNT_ID}:role/{EC2_IAM_ROLE_NAME}"


def extract_and_transform_data(**kwargs):
    """
    Connects to Postgres, extracts data, transforms it using a pandas script,
    and returns the transformed data as a string.
    """
    # Use the PostgresHook to connect to our RDS database
    pg_hook = PostgresHook(postgres_conn_id='postgres_rds')
    connection = pg_hook.get_conn()
    cursor = connection.cursor()
    
    # SQL query to extract data
    query = "SELECT * FROM sales_data;"
    cursor.execute(query)
    
    # Fetch data and column names
    data = cursor.fetchall()
    column_names = [desc[0] for desc in cursor.description]
    
    # Close the connection
    cursor.close()
    connection.close()
    
    if not data:
        raise ValueError("No data extracted from the source database.")

    # Create a CSV in-memory
    output = io.StringIO()
    output.write(','.join(column_names) + '\n')
    for row in data:
        output.write(','.join([str(item) for item in row]) + '\n')
    
    csv_string = output.getvalue()
    
    # Call the transformation function
    transformed_data = transform_sales_data(csv_string)
    
    # Push the transformed data to XComs
    kwargs['ti'].xcom_push(key='transformed_data', value=transformed_data)


def load_data_to_s3(**kwargs):
    """
    Takes the transformed data from XComs and loads it into an S3 bucket.
    """
    # Retrieve the transformed data from the previous task
    transformed_data = kwargs['ti'].xcom_pull(key='transformed_data', task_ids='extract_and_transform_task')
    
    if not transformed_data:
        raise ValueError("No transformed data found in XComs.")
        
    # Use the S3Hook to interact with S3
    s3_hook = S3Hook(aws_conn_id='aws_default')
    
    # Define the S3 path using the environment variable
    bucket_name = S3_BUCKET_NAME
    s3_key = f"processed_sales_data/sales_{datetime.now().strftime('%Y%m%d')}.csv"
    
    # Load the string data into S3
    s3_hook.load_string(
        string_data=transformed_data,
        key=s3_key,
        bucket_name=bucket_name,
        replace=True
    )
    
    print(f"Data loaded successfully to s3://{bucket_name}/{s3_key}")
    kwargs['ti'].xcom_push(key='s3_key', value=s3_key)
    kwargs['ti'].xcom_push(key='s3_bucket', value=bucket_name)


with DAG(
    dag_id='aws_sales_etl_pipeline',
    start_date=datetime(2023, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    default_args={
        'owner': 'airflow',
        'retries': 2,
        'retry_delay': timedelta(minutes=2),
        'aws_conn_id': 'aws_default' # Default AWS connection
    },
    tags=['aws', 'etl', 'sales'],
) as dag:

    extract_and_transform_task = PythonOperator(
        task_id='extract_and_transform_task',
        python_callable=extract_and_transform_data,
    )

    load_to_s3_task = PythonOperator(
        task_id='load_to_s3_task',
        python_callable=load_data_to_s3,
    )
    
    create_redshift_table = PostgresOperator(
        task_id='create_redshift_table',
        postgres_conn_id='redshift_dw',
        sql="""
            CREATE TABLE IF NOT EXISTS public.sales_analytics (
                row_id INT,
                order_id VARCHAR(255),
                order_date DATE,
                ship_date DATE,
                ship_mode VARCHAR(255),
                customer_id VARCHAR(255),
                customer_name VARCHAR(255),
                segment VARCHAR(255),
                country VARCHAR(255),
                city VARCHAR(255),
                state VARCHAR(255),
                postal_code INT,
                region VARCHAR(255),
                product_id VARCHAR(255),
                category VARCHAR(255),
                sub_category VARCHAR(255),
                product_name VARCHAR(max),
                sales NUMERIC(10, 2),
                quantity INT,
                discount NUMERIC(10, 2),
                profit NUMERIC(10, 4),
                processing_date DATE
            );
        """
    )
    
    # This task uses the Redshift COPY command for efficient loading from S3
    # The IAM_ROLE is now passed as a parameter using Jinja templating
    load_s3_to_redshift = PostgresOperator(
        task_id='load_s3_to_redshift',
        postgres_conn_id='redshift_dw',
        sql="""
            COPY public.sales_analytics
            FROM 's3://{{ ti.xcom_pull(key='s3_bucket', task_ids='load_to_s3_task') }}/{{ ti.xcom_pull(key='s3_key', task_ids='load_to_s3_task') }}'
            IAM_ROLE '{{ params.iam_role_arn }}'
            FORMAT AS CSV
            IGNOREHEADER 1;
        """,
        params={'iam_role_arn': REDSHIFT_IAM_ROLE_ARN}
    )

    extract_and_transform_task >> load_to_s3_task >> create_redshift_table >> load_s3_to_redshift