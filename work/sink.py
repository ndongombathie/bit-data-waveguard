from pyspark.sql.functions import to_json, struct, sum as spark_sum
from pyspark.sql import SparkSession

from sparkSession import create_spark_session


spark = create_spark_session()

# ─── SINK 1 : Écriture vers le topic Kafka 'fraud-alerts' ─────
def write_to_kafka(df, fraud_type_label):
    return df \
    .select(to_json(struct('*')).alias('value')) \
    .writeStream \
    .format('kafka') \
    .option('kafka.bootstrap.servers', 'localhost:9092') \
    .option('topic', 'fraud-alerts') \
    .option('checkpointLocation', f's3a://waveguard/checkpoints/checkpoint_{fraud_type_label}') \
    .outputMode('update') \
    .start()
    
    
# ─── SINK 2 : Écriture dans le Data Lake locl (Parquet) ──────
def write_to_datalake(df, fraud_type_label):
    return (
        df.writeStream
        .format("parquet")
        .option("path", f"s3a://waveguard/{fraud_type_label}")
        .option(
            "checkpointLocation",
            f"s3a://waveguard/checkpoints/{fraud_type_label}")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )
    