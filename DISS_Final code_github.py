#!/usr/bin/env python
# coding: utf-8

# ### DATASET

# ##### https://firms.modaps.eosdis.nasa.gov/country/ - Dataset link

# In[1]:


#Syntax
import os
import pandas as pd
from datetime import datetime
import matplotlib.pyplot as plt
import seaborn as sns
from pyspark.sql import SparkSession
from pyspark.sql.functions import lit, concat_ws, to_timestamp, lpad
from pyspark.sql.functions import month, count


# ### 1. DATA-INGESTION LAYER

# This section consists of all the JAR versions and validates the AWS credentials which is essential to start the spark session

# In[2]:


import os
from pyspark.sql import SparkSession

# Jars
os.environ["PYSPARK_SUBMIT_ARGS"] = (
    "--jars file:///C:/spark_jars/hadoop-aws-3.3.4.jar,"
    "file:///C:/spark_jars/aws-java-sdk-bundle-1.12.262.jar,"
    "file:///C:/spark_jars/postgresql-42.7.3.jar pyspark-shell"
)

# Credentials 
ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID")
SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
BUCKET_NAME = os.getenv("S3_BUCKET_NAME", "wildfire-dataset-raghul")

if not ACCESS_KEY or not SECRET_KEY:
    raise ValueError(
        "Missing AWS credentials. Set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY in Windows Environment Variables."
    )

# Activating spark session
spark = (
    SparkSession.builder
    .appName("S3 Read and PostgreSQL Write")
    .config("spark.hadoop.fs.s3a.access.key", ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key", SECRET_KEY)
    .config("spark.hadoop.fs.s3a.endpoint", "s3.eu-north-1.amazonaws.com")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .getOrCreate()
)

print(f"Spark started successfully — version: {spark.version}")


# This section lists all the raw data files which was uploaded in the AWS S3 storage bucket

# In[3]:


# Listing all files in S3 bucket:

print("Files in S3 bucket:")
files_df = spark.read.format("binaryFile") \
    .load(f"s3a://{BUCKET_NAME}/*") \
    .select("path")

for row in files_df.collect():
    print(row.path)


# This section reads of raw CSV wildfire data files from AWS S3 storage with Spark. It infers the schema, and gets the data ready for transform by loading each year-country file.

# In[4]:


# Read csv files:
FILE_KEY = "viirs-snpp_2021_Greece.csv"
s3_path = f"s3a://{BUCKET_NAME}/{FILE_KEY}"

df = spark.read.csv(s3_path, header=True, inferSchema=True)
df.show(5)


# ### 2. DATA-PROCESSING LAYER

# ##### EXPLORATORY DATA ANALYSIS (EDA)

# ###### PYSPARK EDA:

# #### Data Merging
# All the annual data is combined into one single DataFrame and added with country, year, and time stamp columns.
# This makes it consistent and ready to aggregate and analyze it.

# In[5]:


# List of files to merge:
files_info = [
    ("s3a://wildfire-dataset-raghul/viirs-snpp_2021_Spain.csv", "ESP", 2021),
    ("s3a://wildfire-dataset-raghul/viirs-snpp_2021_Portugal.csv", "PRT", 2021),
    ("s3a://wildfire-dataset-raghul/viirs-snpp_2021_Greece.csv", "GRC", 2021),
    ("s3a://wildfire-dataset-raghul/viirs-snpp_2022_Spain.csv", "ESP", 2022),
    ("s3a://wildfire-dataset-raghul/viirs-snpp_2022_Portugal.csv", "PRT", 2022),
    ("s3a://wildfire-dataset-raghul/viirs-snpp_2022_Greece.csv", "GRC", 2022),
    ("s3a://wildfire-dataset-raghul/viirs-snpp_2023_Spain.csv", "ESP", 2023),
    ("s3a://wildfire-dataset-raghul/viirs-snpp_2023_Portugal.csv", "PRT", 2023),
    ("s3a://wildfire-dataset-raghul/viirs-snpp_2023_Greece.csv", "GRC", 2023),
    ("s3a://wildfire-dataset-raghul/viirs-snpp_2024_Spain.csv", "ESP", 2024),
    ("s3a://wildfire-dataset-raghul/viirs-snpp_2024_Portugal.csv", "PRT", 2024),
    ("s3a://wildfire-dataset-raghul/viirs-snpp_2024_Greece.csv", "GRC", 2024)
]

# Merging Process:
merged_df = None
for path, country, year in files_info:
    df_temp = spark.read.csv(path, header=True, inferSchema=True)
    df_temp = df_temp.withColumn("country", lit(country)).withColumn("year", lit(year))
    df_temp = df_temp.withColumn("acq_time", lpad("acq_time", 4, "0"))
    df_temp = df_temp.withColumn(
        "timestamp", to_timestamp(concat_ws(" ", "acq_date", "acq_time"), "yyyy-MM-dd HHmm")
    )
    merged_df = df_temp if merged_df is None else merged_df.union(df_temp)
    
merged_df.cache()
print("Merged DataFrame created")
print("Total records:", merged_df.count())
merged_df.printSchema()


# Displays the first 5 rows of the cleaned and enriched dataset.
# Used for sanity check before aggregations or export.

# In[6]:


# First 5 rows of the merged and transformed dataset
merged_df.select(
    "latitude",
    "longitude",
    "acq_date",
    "year",
    "country",
    "frp",
    "confidence",
    "daynight"
).show(5, truncate=False)


# In this section the fire incidents are categorized in terms of the year and country, and the total detections are counted.
# This information is then presented through the dashboard by Power BI.

# In[7]:


# 2.1 Fire counts by Year & Country

print("Fire counts by Year & Country")
fire_counts = merged_df.groupBy("year", "country") \
    .agg(count("*").alias("fire_count")) \
    .orderBy("year", "country")
fire_counts.show(truncate=False)


# In[8]:


# 2.2 Monthly Fire Trends

print("Monthly Fire Trend by Country (2021–2024)")
monthly_trend = merged_df.withColumn("month", month("timestamp")) \
    .groupBy("month", "country") \
    .agg(count("*").alias("monthly_fire_count")) \
    .orderBy("month", "country")

monthly_trend.show(truncate=False)


# In[9]:


#2.3 Confidence Level Distribution

print("Fire Detection Confidence Level Distribution")
confidence_distribution = merged_df.groupBy("confidence") \
    .agg(count("*").alias("count")) \
    .orderBy("count", ascending=False)

confidence_distribution.show()


# ###### PANDAS EDA

# In[10]:


# 2.4 Day vs Night Detection

pdf = merged_df.select("daynight").toPandas()
daynight_dist = pdf['daynight'].value_counts()
plt.figure(figsize=(6, 6))
daynight_dist.plot(
    kind='pie',
    autopct='%1.1f%%',
    startangle=90,
    colors=['#FF9999', '#99CCFF'],
    labels=['Day', 'Night'] if 'D' in daynight_dist.index else None,
    legend=False
)
plt.title("Day vs Night Fire Detections")
plt.ylabel("")
plt.tight_layout()
plt.show()


# In[11]:


# 2.5 Fire Radiative Power (FRP) Summary

frp_df = merged_df.select("country", "frp").toPandas()
print("Fire Radiative Power (FRP) Summary Statistics by Country:")
print(frp_df.groupby("country")["frp"].describe())
print(" ")
plt.figure(figsize=(8, 6))
sns.boxplot(x="country", y="frp", data=frp_df)
plt.title("FRP Distribution by Country (2021–2024)")
plt.ylabel("Fire Radiative Power")
plt.xlabel("Country")
plt.tight_layout()
plt.show()


# ### 3. DATA-STORAGE LAYER

# #### PostgreSQL

# In[15]:


print("Setting PostgreSQL connection details")

jdbc_url = "jdbc:postgresql://localhost:5432/wildfire"
connection_properties = {
    "user": "postgres",
    "password": os.getenv("PGPASSWORD"),
    "driver": "org.postgresql.Driver"
}

if not connection_properties["password"]:
    raise ValueError("PGPASSWORD is not set in Environment Variables.")

print("JDBC connection configuration set!")


# In[13]:


# Merged_df preview
try:
    print("Previewing merged_df:")
    merged_df.show(5)
except NameError:
    print("'merged_df' not found! define it before writing.")

# Write merged_df to PostgreSQL
try:
    print("Writing DataFrame to PostgreSQL table: wildfire_data...")
    merged_df.write \
        .jdbc(url=jdbc_url, table="wildfire_data", mode="overwrite", properties=connection_properties)
    print("Data written successfully to PostgreSQL!")
except Exception as e:
    print("Error while writing to PostgreSQL:", e)


# In[14]:


# Read back for verification
try:
    print("Reading data back from PostgreSQL for verification...")
    df_check = spark.read.jdbc(url=jdbc_url, table="wildfire_data", properties=connection_properties)
    df_check.show(5)
    print("Read-back successful!")
except Exception as e:
    print("Error while reading from PostgreSQL:", e)


# ### 4. OUTPUT & DELIVERY LAYER

# The last layer of the project is the Visualization Layer and in this layer, 
# Results of the transformed wildfire data will be provided in the form of visualizations through Power BI.
# Once the ETL is done with PySpark and stored on a local PostgreSQL database,
# Then the cleaned data can be imported into Power BI Desktop to be visualized manually.
# 

# The Power BI dashboard includes the following key performance indicators (KPIs) and charts:
# 
# - **Total Wildfires** (Card)
# - **Total Fire Radiative Power (FRP)** (Card)
# - **Confidence Level Distribution** (Bar/Pie Chart)
# - **Year-wise Trend of Wildfires** (Line Chart)
# - **Day vs Night Wildfires** (Stacked Bar Chart)
# - **Geographical Distribution of Fires** (Map using Latitude and Longitude)
# 

# ### 5. AUTOMATION

# ETL Automation – PySpark + windows Task Scheduler
# A .bat script was created to run PySpark ETL python script.
# 
# This script:
# - Links to AWS S3 and downloads newest wildfire CSV files.
# - PySpark with PySpark cleansing, formatting, filtering
# - Outputs the last results to a PostgreSQL database.
# - The .bat is set as a weekly scheduled to run via Windows task scheduler.
# 
# Using this we can have automated data updating to PostgreSQL database.
# 
# Due Date: Every sunday of the week at a determined time (12PM).
# 
# **Tools Used: PySpark, Windows .bat file, Task Scheduler, PostGRESQL**
