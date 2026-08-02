from pyspark.sql import SparkSession

def create_spark_session():
    spark = SparkSession.builder \
        .appName("WaveGuard_FraudDetector") \
        .config("spark.driver.memory", "1g")\
        .config(
            "spark.jars.packages",
            ",".join([
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0",
                "org.apache.hadoop:hadoop-aws:3.3.4",
                "com.amazonaws:aws-java-sdk-bundle:1.12.262"
            ])
        ) \
        .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "admin") \
        .config("spark.hadoop.fs.s3a.secret.key", "password") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config(
                "spark.sql.streaming.checkpointLocation",
                "s3a://waveguard/checkpoints"
            )\
        .getOrCreate()
    return spark