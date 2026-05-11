from pyspark.sql import SparkSession
from pyspark.sql.functions import monotonically_increasing_id

def main():
    spark = SparkSession.builder \
        .appName("Gold_Layer_Star_Schema") \
        .getOrCreate()

    bronze_path = "hdfs://hadoop-namenode:9000/data/bronze/student_health"
    df = spark.read.json(bronze_path)
    print(df.columns)
    # Clean Column Names (Remove spaces and special chars)
    for c in df.columns:
        clean_name = c.replace(" ", "_").replace("(", "").replace(")", "").replace("?", "")
        df = df.withColumnRenamed(c, clean_name)

    # Add a unique Student ID if not present
    df = df.withColumn("student_key", monotonically_increasing_id())

    # 1. Dimension: Student Demographics
    # Using the actual column names from your log
    dim_student = df.select("student_key", "gender", "age", "mental_health_index").dropDuplicates()

    # 2. Dimension: Course Info
    dim_course = df.select("academic_year").distinct()

    # 3. Fact Table: Mental Health Metrics
    fact_mental_health = df.select(
    "student_key",
    # "Course",  # Verify if this exists under a different name
    "academic_performance", # Potentially your CGPA equivalent
    "stress_level",
    "depression_score",     # Changed from Depression
    "anxiety_score",        # Changed from Anxiety
    "sleep_hours",
    "financial_stress"
)

    # Write to Gold Layer (Parquet)
    paths = {
        "dim_student": "hdfs://hadoop-namenode:9000/data/gold/dim_student",
        "dim_course": "hdfs://hadoop-namenode:9000/data/gold/dim_course",
        "fact_mental_health": "hdfs://hadoop-namenode:9000/data/gold/fact_mental_health"
    }

    dim_student.write.mode("overwrite").parquet(paths["dim_student"])
    dim_course.write.mode("overwrite").parquet(paths["dim_course"])
    fact_mental_health.write.mode("overwrite").parquet(paths["fact_mental_health"])

    print("✅ Gold Phase Completed!")
    print("✅ Gold Star Schema Created Successfully!")
    spark.stop()

if __name__ == "__main__":
    main()