from sparkSession import create_spark_session
from pyspark.sql.functions import (
    from_json, col, window, count, sum as spark_sum,
    current_timestamp, lit
    )
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    TimestampType, BooleanType
    )

from sink import write_to_kafka, write_to_datalake

spark = create_spark_session()

spark.sparkContext.setLogLevel('WARN')

# ─── Schéma JSON des transactions 
schema = StructType([
                StructField('transaction_id', StringType(), True),
                StructField('timestamp',TimestampType(), True),
                StructField('sender_id',StringType(), True),
                StructField('receiver_id',StringType(), True),
                StructField('amount_fcfa',DoubleType(), True),
                StructField('transaction_type',StringType(), True),
                StructField('location',StringType(), True),
                StructField('latitude',DoubleType(), True),
                StructField('longitude',DoubleType(), True),
                StructField('is_flagged',BooleanType(), True),
                ])

# ─── Lecture du flux Kafka
raw_stream = spark.readStream \
    .format('kafka') \
    .option('kafka.bootstrap.servers', 'localhost:9092') \
    .option('subscribe', 'transactions') \
    .option('startingOffsets', 'latest') \
    .load()
    

raw_stream.printSchema()

# ─── Parsing et extraction
parsed_df = raw_stream \
    .selectExpr('CAST(value AS STRING) as json_str', 'timestamp as kafka_ts') \
    .select(from_json(col('json_str'), schema).alias('data'), col('kafka_ts')) \
    .select('data.*', 'kafka_ts')



# ─── Watermark : tolérance aux messages en retard ──────────────
df_with_watermark = parsed_df.withWatermark('timestamp', '2 minutes')

# ─── RÈGLE 1 : Fraude par vélocité ────────────────────────────
# > 5 transactions depuis un même compte en 5 minutes (slide: 1 min)
velocity_fraud = df_with_watermark \
    .groupBy(
        window(col('timestamp'), '5 minutes', '1 minute'), # fenêtre glissante
        col('sender_id'))\
        .agg(count('*').alias('tx_count')) \
        .filter(col('tx_count') > 5) \
        .select(
        col('sender_id'),
        col('window.start').alias('window_start'),
        col('window.end').alias('window_end'),
        col('tx_count'),
        lit('VELOCITY_FRAUD').alias('fraud_type'),
        current_timestamp().alias('detected_at')
        )
        
        

#2.3 Règle 2 — Fraude par volume (à implémenter)
volume_fraud=df_with_watermark\
    .groupBy(
        window(col('timestamp'), '10 minutes', '2 minute'), # fenêtre glissante(10 minutes, 2 minutes)
        col('sender_id'))\
        .agg(spark_sum(col('amount_fcfa')).alias('total_amount'))\
        .filter(col('total_amount') > 500_000) \
        .select(
        col('sender_id'),
        col('window.start').alias('window_start'),
        col('window.end').alias('window_end'),
        col('total_amount'),
        lit('VOLUME_FRAUD').alias('fraud_type'),
        current_timestamp().alias('detected_at'))
        
# ─── RÈGLE 3 : Fraude par montant (à implémenter)
high_amount = parsed_df \
    .filter(col("amount_fcfa") > 1_000_000) \
    .select(
        "sender_id",
        "receiver_id",
        "amount_fcfa",
        "timestamp",
        lit("HIGH_AMOUNT_FRAUD").alias("fraud_type"),
        current_timestamp().alias("detected_at")
    )
        
        
velocity_fraud_by_region = (
    df_with_watermark
    .groupBy(
        window(col("timestamp"), "5 minutes", "1 minute"),
        col("location"),
        col("latitude"),
        col("longitude")
    )
    .agg(count("*").alias("tx_count"))
    .filter(col("tx_count") > 5)
    .select(
        "location",
        "latitude",
        "longitude",
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "tx_count",
        lit("VELOCITY_FRAUD").alias("fraud_type"),
        current_timestamp().alias("detected_at")
    )
)


volume_fraud_by_region=df_with_watermark\
    .groupBy(
        window(col('timestamp'), '10 minutes', '2 minute'), # fenêtre glissante(10 minutes, 2 minutes)
        col('location'),
        col('latitude'),
        col('longitude')
        )\
        .agg(spark_sum(col('amount_fcfa')).alias('total_amount'))\
        .filter(col('total_amount') > 500_000) \
        .select(
        col('location'),
        col('latitude'),
        col('longitude'),
        col('window.start').alias('window_start'),
        col('window.end').alias('window_end'),
        col('total_amount'),
        lit('VOLUME_FRAUD').alias('fraud_type'),
        current_timestamp().alias('detected_at'))
        
parsed_df.writeStream \
    .format("console") \
    .outputMode("append") \
    .start()
    
    

# ─── Lancement des queries
q1_kafka = write_to_kafka(velocity_fraud, 'velocity')
q1_datalake = write_to_datalake(velocity_fraud, 'velocity')

q2_kafka = write_to_kafka(volume_fraud, 'volume')
q2_datalake = write_to_datalake(volume_fraud, 'volume')

q3_kafka = write_to_kafka(high_amount, 'high_amount')
q3_datalake = write_to_datalake(high_amount, 'high_amount')


q4_datalake = write_to_datalake(velocity_fraud_by_region, 'velocity_by_region')
q5_datalake = write_to_datalake(volume_fraud_by_region, 'volume_by_region')
    
spark.streams.awaitAnyTermination()
