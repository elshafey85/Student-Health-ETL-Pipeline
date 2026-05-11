from pyspark.sql import SparkSession

def main():
    # Use lowercase keys for maximum compatibility with the JDBC driver
    sf_options = {
        "sfurl": "FIUNRJF-DX93785.snowflakecomputing.com",
        "sfuser": "mostafa",
        "sfpassword": "hdFf$)DoB6$%93NIB",
        "sfdatabase": "STUDENT_HEALTH_DB",
        "sfschema": "RAW_DATA",
        "sfwarehouse": "COMPUTE_WH",
        "sfrole": "ACCOUNTADMIN"
    }

    spark = SparkSession.builder \
        .appName("Load_Health_to_Snowflake") \
        .getOrCreate()

    # FORCE THE CONTEXT: This dummy read often fixes the "no current database" issue
    # by forcing the driver to establish the session context early.
    try:
        spark.read \
            .format("net.snowflake.spark.snowflake") \
            .options(**sf_options) \
            .option("query", "SELECT current_database(), current_schema()") \
            .load().collect()
        print("✅ Session context established.")
    except Exception as e:
        print(f"⚠️ Warning during context setup: {e}")

    tables = ["dim_student", "dim_course", "fact_mental_health"]

    for table in tables:
        hdfs_path = f"hdfs://hadoop-namenode:9000/data/gold/{table}"
        print(f"Processing {table}...")
        
        df = spark.read.parquet(hdfs_path).fillna(0)

        # Using FULLY QUALIFIED table names is the strongest fix
        target_table = f"STUDENT_HEALTH_DB.RAW_DATA.{table.upper()}"

        df.write \
            .format("net.snowflake.spark.snowflake") \
            .options(**sf_options) \
            .option("dbtable", target_table) \
            .mode("overwrite") \
            .save()
        
        print(f"Successfully loaded {table} to Snowflake.")

    spark.stop()

if __name__ == "__main__":
    main()