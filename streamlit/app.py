import streamlit as st
import pandas as pd
import psycopg2
import os

# --- Page Configuration ---
st.set_page_config(
    page_title="Sales Dashboard",
    page_icon="📊",
    layout="wide",
)

# --- Database Connection ---
@st.cache_resource
def get_redshift_connection():
    """Establishes a connection to the Redshift data warehouse."""
    try:
        conn = psycopg2.connect(
            host=os.environ.get("REDSHIFT_HOST", "your_redshift_endpoint.region.redshift.amazonaws.com"),
            port=os.environ.get("REDSHIFT_PORT", "5439"),
            user=os.environ.get("REDSHIFT_USER", "your_redshift_user"),
            password=os.environ.get("REDSHIFT_PASSWORD", "your_redshift_password"),
            dbname=os.environ.get("REDSHIFT_DBNAME", "dev")
        )
        print("Redshift connection successful")
        return conn
    except Exception as e:
        st.error(f"Error connecting to Redshift: {e}")
        print(f"Connection Error: {e}")
        return None

# --- Data Loading ---
@st.cache_data(ttl=600) # Cache data for 10 minutes
def load_data():
    """Loads sales data from the Redshift warehouse."""
    conn = get_redshift_connection()
    if conn:
        query = "SELECT * FROM public.sales_analytics;"
        df = pd.read_sql(query, conn)
        df['order_date'] = pd.to_datetime(df['order_date'])
        return df
    return pd.DataFrame() # Return empty dataframe on error


# --- Main Application ---
st.title("📊 Sales Analytics Dashboard")

df = load_data()

if df.empty:
    st.warning("No data loaded. Please check the Redshift connection and ensure the ETL pipeline has run.")
else:
    # --- KPIs ---
    total_sales = df['sales'].sum()
    total_profit = df['profit'].sum()
    total_orders = df['order_id'].nunique()

    col1, col2, col3 = st.columns(3)
    col1.metric("Total Sales", f"${total_sales:,.2f}")
    col2.metric("Total Profit", f"${total_profit:,.2f}")
    col3.metric("Total Orders", f"{total_orders:,}")
    
    st.markdown("---")

    # --- Charts ---
    c1, c2 = st.columns((7,3))
    with c1:
        # Time Series Chart
        st.subheader("Sales Over Time")
        sales_over_time = df.set_index('order_date').resample('M')['sales'].sum()
        st.line_chart(sales_over_time)

    with c2:
        # Sales by Category
        st.subheader("Sales by Category")
        sales_by_category = df.groupby('category')['sales'].sum().sort_values(ascending=False)
        st.bar_chart(sales_by_category)

    # --- Detailed Data View ---
    st.subheader("Raw Data")
    st.dataframe(df)
