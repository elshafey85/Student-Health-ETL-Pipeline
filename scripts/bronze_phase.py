from pyspark.sql import SparkSession

def main():
    spark = SparkSession.builder \
        .appName("Bronze_Layer_Student_Health") \
        .getOrCreate()

    input_path = "hdfs://hadoop-namenode:9000/tmp/landing/*.csv"

    print("Reading raw Student Health CSV batches...")
    df = spark.read.csv(input_path, header=True, inferSchema=True)

    if not df.isEmpty():
        hdfs_bronze_path = "hdfs://hadoop-namenode:9000/data/bronze/student_health"
        print(f"Appending data to HDFS at {hdfs_bronze_path}...")
        df.write.mode("append").json(hdfs_bronze_path)
        print("✅ Bronze Phase Completed!")
    
    spark.stop()

if __name__ == "__main__":
    main()