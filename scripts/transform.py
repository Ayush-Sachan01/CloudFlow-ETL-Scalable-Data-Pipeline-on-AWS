import pandas as pd
import io

def transform_sales_data(data_as_string: str) -> str:
    """
    Transforms the raw sales data.
    - Converts date columns to datetime objects.
    - Creates a 'processing_date' column.
    - Ensures numerical columns are of the correct type.
    """
    # Read the string data into a pandas DataFrame
    df = pd.read_csv(io.StringIO(data_as_string))

    # --- Transformations ---
    # Convert date columns to datetime
    df['order_date'] = pd.to_datetime(df['order_date'])
    df['ship_date'] = pd.to_datetime(df['ship_date'])

    # Ensure numeric columns are numeric, coercing errors
    numeric_cols = ['sales', 'quantity', 'discount', 'profit', 'postal_code']
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors='coerce')

    # Fill any NaNs that might result from coercion
    df.fillna({
        'sales': 0,
        'quantity': 0,
        'discount': 0,
        'profit': 0,
        'postal_code': 0
    }, inplace=True)

    # Add a processing timestamp
    df['processing_date'] = pd.to_datetime('today').strftime('%Y-%m-%d')
    
    print("Data transformation complete.")
    
    # Return the transformed data as a CSV string
    return df.to_csv(index=False)
