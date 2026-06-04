# Databricks notebook source
#!pip install supabase python-dotenv

# COMMAND ----------


from supabase import create_client
from dotenv import load_dotenv
import os
import random
from datetime import datetime, timezone

# Cargar variables de entorno
load_dotenv()
SUPABASE_URL = os.getenv('SUPABASE_URL')
SUPABASE_KEY = os.getenv('SUPABASE_KEY')

# COMMAND ----------

#dbutils.library.restartPython()

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.types import *

from datetime import datetime, timedelta
import random
import pandas as pd

# COMMAND ----------


# Crear la base de datos
spark.sql("CREATE DATABASE IF NOT EXISTS user_health_db")

# Usar la base de datos
spark.sql("USE user_health_db")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS users_measurements (
# MAGIC     user_id STRING,
# MAGIC     email STRING,
# MAGIC     weight_kg DOUBLE,
# MAGIC     height_m DOUBLE,
# MAGIC     bmi DOUBLE,
# MAGIC     bmi_category STRING,
# MAGIC     image_path STRING,
# MAGIC     created_at TIMESTAMP
# MAGIC )

# COMMAND ----------

"""
Script to sync data from Supabase Postgres table to Databricks table
Requisites:
    pip install supabase python-dotenv databricks-sql-connector
"""

from supabase import create_client
from dotenv import load_dotenv
import os

load_dotenv()
SUPABASE_URL = os.getenv('SUPABASE_URL')
SUPABASE_KEY = os.getenv('SUPABASE_KEY')
# Connect to Supabase
#SUPABASE_URL = "https://amvahbmiqemmacywyutl.supabase.co"
#SUPABASE_KEY = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6ImFtdmFoYm1pcWVtbWFjeXd5dXRsIiwicm9sZSI6InNlcnZpY2Vfcm9sZSIsImlhdCI6MTc2MjUyNzU1NywiZXhwIjoyMDc4MTAzNTU3fQ.MILZXJCLb7AB3xC0v-goCAaXIxFRL2j2jCkvr9NRog4"

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)

# Table names
SUPABASE_TABLE = "users_measurements"
DATABRICKS_TABLE = "users_measurements"

def read_from_supabase():
    """Reads all data from Supabase table"""
    print("Reading data from Supabase...")
    res = supabase.table(SUPABASE_TABLE).select("user_id,email,weight_kg,height_m,bmi,bmi_category,image_path,created_at").execute()
    data = res.data
    print(f"Fetched {len(data)} rows.")
    return data

def insert_into_databricks(data):
    """
    Insert data into Databricks table using PySpark DataFrame.
    Works directly in Databricks notebooks.
    """
    from pyspark.sql import SparkSession
    from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
    from datetime import datetime
    import pandas as pd

    print(f"Preparing to insert {len(data)} records into Databricks table '{DATABRICKS_TABLE}'...")

    # Convert list of dicts to pandas DataFrame
    df_pd = pd.DataFrame(data)

    # Convert 'created_at' to datetime if it's a string
    if 'created_at' in df_pd.columns:
        df_pd['created_at'] = pd.to_datetime(df_pd['created_at'], utc=True)

# Define schema
    schema = StructType([
        StructField("user_id", StringType(), True),
        StructField("email", StringType(), True),  # Fixed: StringType instead of DoubleType
        StructField("weight_kg", DoubleType(), True),
        StructField("height_m", DoubleType(), True),
        StructField("bmi", DoubleType(), True),
        StructField("bmi_category", StringType(), True),
        StructField("image_path", StringType(), True),
        StructField("created_at", TimestampType(), True)
    ])
    # Create Spark DataFrame
    spark_df = spark.createDataFrame(df_pd, schema=schema)

    # Write to Databricks table (append mode)
    spark_df.write.mode("append").saveAsTable(DATABRICKS_TABLE)

    print(f"✅ Successfully inserted {len(data)} records into '{DATABRICKS_TABLE}'.")


def main():
    data = read_from_supabase()
    if data:
        insert_into_databricks(data)
    else:
        print("No data to insert.")

if __name__ == "__main__":
    main()


# COMMAND ----------

