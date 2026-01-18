
                                   Wildfire Incidents in Southern Europe: An Automated, Satellite-Based Data Engineering and BI Approach
								   ------------------------------------------------------------------------------------------------------
								   
1. Project Overview:
----------------------

- This research project examines wildfire cases in Southern Europe (Spain, Portugal, Greece) based on the data of VIIRS satellite fire detection.
- It creates an automated dataset with the use of the PySpark ETL pipeline, extracts data stored in AWS S3, loads data in PostgreSQL and visualizes data in Power BI.

2. Pre-requisites:
--------------------

Hardware/Software Requirements:

- OS: Windows 10/11

- RAM: At least 8GB

- Python 3.9+

- Apache Spark with PySpark

- PostgreSQL (version ≥ 14)

- Power BI Desktop

- Python Packages Required : pip install pyspark pandas psycopg2-binary boto3

3. Project Structure:
----------------------

      project/
        │
       data/ 
	    │
	   scripts/             
        │
    etl_pipeline.ipynb  
        │
     dashboard/             
        │
     readme.txt      

4. Data Source:
----------------

VIIRS Active Fire Data (downloaded from NASA FIRMS – https://firms.modaps.eosdis.nasa.gov/country/ - Dataset link)

Format: CSV

Columns used: latitude, longitude, acq_date, acq_time, satellite, confidence, version, bright_ti5, frp, daynight	 

5. Running the Code
---------------------

Step 1 – Configure AWS S3 Access, Ensure your AWS CLI is configured with credentials that can access the S3 bucket containing the VIIRS CSV files.

Step 2 – Open the ETL Script, Launch Jupyter Notebook or VS Code - Open this Project's .ipynb file which is attached in this folder

Step 3 – Execute the Notebook and read CSVs from S3

----- Data Cleaning & Transformation: Extract year, convert confidence codes, filter by country.

----- Save Cleaned Data to PostgreSQL

Step 4 – Automate the Pipeline (Optional)and run the provided .bat script to execute the pipeline automatically using Windows Task Scheduler.

Step 5 – Load Data into Power BI and Open the provided .pbix file, Refresh the data from PostgreSQL to see updated KPIs and visualizations.


6. Output & Analysis:
----------------------

Analysis 1: Spatiotemporal Patterns – Yearly & monthly fire trends by country

Analysis 2: Fire Behaviour – confidence levels & FRP Trends

Analysis 3: Detection Conditions – Day vs night fire occurrence patterns


If you have any questions about running this project 

Contact: 
Name  : Raghul Sureshbabu 
Email : x23377755@student.ncirl.ie

