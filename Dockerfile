FROM apache/airflow:2.9.2
USER root
RUN apt-get update && apt-get install -y python3-pip
USER airflow
RUN pip install streamlit snowflake-connector-python pandas python-dotenv plotly

