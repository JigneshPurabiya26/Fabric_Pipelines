# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "76e89844-3a1e-408c-92f0-9d6e07eea599",
# META       "default_lakehouse_name": "LH_BRONZE",
# META       "default_lakehouse_workspace_id": "b68fd879-33c4-455c-973c-7953522e747f",
# META       "known_lakehouses": [
# META         {
# META           "id": "76e89844-3a1e-408c-92f0-9d6e07eea599"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql.functions import *

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

file_name = "patients"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .option("delimiter", ",")
    .csv(f"Files/raw/{file_name}")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

final_df = df.withColumn('bronze_ingestion_timestamp',current_timestamp())\
            .withColumn("bronze_ingestion_date",to_date("bronze_ingestion_timestamp"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    final_df.write
    .format("delta")
    .mode("append")
    .partitionBy("bronze_ingestion_date")
    .saveAsTable(f"{file_name}_raw")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
