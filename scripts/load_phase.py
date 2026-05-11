from pyspark.sql import SparkSession

def main():
    sf_options = {
        "sfURL": "FIUNRJF-DX93785.snowflakecomputing.com",
        "sfUser": "mostafa",
        "sfPassword": "hdFf$)DoB6$%93NIB",
        "sfDatabase": "STUDENT_HEALTH_DB",
        "sfSchema": "RAW_DATA",
        "sfWarehouse": "COMPUTE_WH",
        "sfRole": "ACCOUNTADMIN"
    }

    spark = SparkSession.builder \
        .appName("Final_Load_to_Snowflake") \
        .getOrCreate()

    # CRITICAL: We'll use the 'dbtable' option to specify the path inside the stage
    tables = ["dim_student", "dim_course", "fact_mental_health"]

    for table in tables:
        hdfs_path = f"hdfs://hadoop-namenode:9000/data/gold/{table}"
        print(f"🚀 STARTING LOAD FOR: {table}")
        
        df = spark.read.parquet(hdfs_path).fillna(0)

        # We are using the options twice: once for the write, 
        # and once to set the session context explicitly
        df.write \
            .format("net.snowflake.spark.snowflake") \
            .options(**sf_options) \
            .option("dbtable", table.upper()) \
            .mode("overwrite") \
            .save()
        
        print(f"✅ SUCCESS: {table} is now in Snowflake.")

    spark.stop()

if __name__ == "__main__":
    main()