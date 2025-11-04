import streamlit as st
import pandas as pd
import plotly.express as px
import snowflake.connector
from dotenv import load_dotenv
import os

# ---------------------------------------------------------
# Load environment variables
# ---------------------------------------------------------
load_dotenv()

# ---------------------------------------------------------
# Snowflake Connection
# ---------------------------------------------------------
def init_connection():
    return snowflake.connector.connect(
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        schema=os.getenv("SNOWFLAKE_SCHEMA")
    )

@st.cache_data(ttl=600)
def load_data_from_snowflake():
    try:
        conn = init_connection()
        query = "SELECT * FROM RAW_UBER_TRIPS;"
        df = pd.read_sql(query, conn)
        conn.close()
        return df
    except Exception as e:
        st.error(f"❌ Error loading data: {e}")
        return pd.DataFrame()

# ---------------------------------------------------------
# Load and clean data
# ---------------------------------------------------------
st.title("🚕 Uber Trips Dashboard (Snowflake)")

df = load_data_from_snowflake()

if df.empty:
    st.warning("⚠️ No data fetched from Snowflake. Please check your table or credentials.")
    st.stop()

# Normalize column names
df.columns = df.columns.str.lower().str.replace(" ", "_")

# Rename columns for easier reference
rename_map = {
    "pickup_datetime": "pickup_datetime",
    "dropoff_datetime": "dropoff_datetime",
    "trip_distance": "trip_distance",
    "fare_amount": "fare_amount",
    "passenger_count": "passenger_count",
    "payment_type": "payment_type",
    "vehicle": "vehicle",
    "surge_fee": "surge_fee"
}
df.rename(columns=rename_map, inplace=True)

# Convert datetime columns
for col in ["pickup_datetime", "dropoff_datetime"]:
    if col in df.columns:
        df[col] = pd.to_datetime(df[col], errors='coerce')

# Convert numeric columns
for col in ["trip_distance", "fare_amount", "passenger_count", "surge_fee"]:
    if col in df.columns:
        df[col] = pd.to_numeric(df[col], errors='coerce')

# ---------------------------------------------------------
# KPIs
# ---------------------------------------------------------
st.subheader("📊 Key Metrics")

col1, col2, col3 = st.columns(3)
col1.metric("Total Trips", len(df))
col2.metric("Total Fare ($)", f"{df['fare_amount'].sum():,.2f}")
col3.metric("Average Distance (km)", f"{df['trip_distance'].mean():.2f}")

# ---------------------------------------------------------
# Filters
# ---------------------------------------------------------
st.sidebar.header("🔍 Filters")
selected_vehicle = st.sidebar.selectbox("Select Vehicle", options=["All"] + sorted(df["vehicle"].dropna().unique().tolist()))
selected_payment = st.sidebar.selectbox("Select Payment Type", options=["All"] + sorted(df["payment_type"].dropna().unique().tolist()))

filtered_df = df.copy()
if selected_vehicle != "All":
    filtered_df = filtered_df[filtered_df["vehicle"] == selected_vehicle]
if selected_payment != "All":
    filtered_df = filtered_df[filtered_df["payment_type"] == selected_payment]

# ---------------------------------------------------------
# Charts
# ---------------------------------------------------------
st.subheader("📈 Data Visualizations")

# 1. Fare Amount by Payment Type
if "payment_type" in filtered_df.columns:
    fig1 = px.bar(filtered_df.groupby("payment_type")["fare_amount"].mean().reset_index(),
                  x="payment_type", y="fare_amount", title="Average Fare by Payment Type")
    st.plotly_chart(fig1, use_container_width=True)

# 2. Trip Distance Distribution
fig2 = px.histogram(filtered_df, x="trip_distance", nbins=30, title="Trip Distance Distribution")
st.plotly_chart(fig2, use_container_width=True)

# 3. Fare Amount Over Time
# if "pickup_datetime" in filtered_df.columns:
#     df_time = filtered_df.copy()
#     df_time["date"] = df_time["pickup_datetime"].dt.date
#     fig3 = px.line(df_time.groupby("date")["fare_amount"].sum().reset_index(),
#                    x="date", y="fare_amount", title="Total Fare Over Time")
#     st.plotly_chart(fig3, use_container_width=True)

# ---------------------------------------------------------
# Raw Data
# ---------------------------------------------------------
st.subheader("🧾 Raw Data")
st.dataframe(filtered_df.head(50))
