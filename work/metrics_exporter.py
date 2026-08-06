import json
import time
from datetime import datetime, timezone
from pyspark.sql.functions import current_timestamp, expr,col
from sparkSession import create_spark_session

spark = create_spark_session()

METRICS_FILE = "waveguard_metrics.json"
METRICS_AMOUNT_FILE = "waveguard_metrics_amount.json"
ALERTS_FILE="waveguard_alerts.json"
ALERT_5MN="waveguard_alerts_5mn.json"
METRICS_AMOUNT_BY_TYPE_FILE = "waveguard_metrics_amount_by_type.json"

history = []
history_amount = []
history_alerts=[]
while True:
    try:
        df_velocity = spark.read.parquet("s3a://waveguard/velocity")
        df_volume = spark.read.parquet("s3a://waveguard/volume")
        df_high_amount = spark.read.parquet("s3a://waveguard/high_amount")
        df_velocity_fraud_by_region = spark.read.parquet("s3a://waveguard/velocity_fraud_by_region")

        velocity_count = df_velocity.count()
        volume_count = df_volume.count()
        high_amount_count = df_high_amount.count()
        

        df_velocity_5m = df_velocity.filter(
            col("detected_at") >= expr("current_timestamp() - INTERVAL 5 MINUTES")
        )

        df_volume_5m = df_volume.filter(
            col("detected_at") >= expr("current_timestamp() - INTERVAL 5 MINUTES")
        )
        
        alerts_by_region = (
                    df_velocity_fraud_by_region
                    .groupBy("location", "latitude", "longitude")
                    .count()
                    .orderBy("count", ascending=False))
        
        alerts_list = [
            {
                "location": row["location"],
                "latitude": row["latitude"],
                "longitude": row["longitude"],
                "alerts": row["count"]
            }
            for row in alerts_by_region.collect()
        ]

        df_velocity.show()
        df_volume.show()
        df_high_amount.show()
        top_fraudster = "N/A"

        if velocity_count > 0:
            top_fraudster = (
                df_velocity
                .groupBy("sender_id")
                .count()
                .orderBy("count", ascending=False)
                .first()["sender_id"]
            )
            
        if high_amount_count > 0:
           largest_transactions = (
            df_high_amount
            .orderBy("amount_fcfa", ascending=False)
            .limit(10)
            )
           
           amount_by_type = (
            df_high_amount
            .groupBy("transaction_type")
            .sum("amount_fcfa")
            .withColumnRenamed("sum(amount_fcfa)", "total_amount"))
           
           amount_by_type_list = [
                {
                    "transaction_type": row["transaction_type"],
                    "total_amount": row["total_amount"]
                }
                for row in amount_by_type.collect()
            ]
           
           largest_transactions_list = [
            {
                "sender_id": row["sender_id"],
                "receiver_id": row["receiver_id"],
                "amount_fcfa": row["amount_fcfa"],
                "detected_at": row["detected_at"].isoformat()
            }
            for row in largest_transactions.collect()
        ]


        metrics = {
            "time": datetime.now(timezone.utc).isoformat(),
            "velocity_alerts": velocity_count,
            "volume_alerts": volume_count,
            "transactions_per_minute": velocity_count + volume_count,
            "top_fraudster": top_fraudster,
        }

        history.append(metrics)
        history = history[-100:]
        
        history_amount.append(largest_transactions_list)
        history_amount = history_amount[-100:]

        with open(METRICS_FILE, "w", encoding="utf-8") as f:
            json.dump(history, f, indent=4)
            
        with open(METRICS_AMOUNT_FILE, "w", encoding="utf-8") as f:
                    json.dump(history_amount[-1], f, indent=4)
                    
        history_alerts.append(alerts_list)
        history_alerts = history_alerts[-100:]
        
        with open(ALERTS_FILE, "w", encoding="utf-8") as f:
            json.dump(history_alerts[-1], f, indent=4)
        
        
        with open(ALERT_5MN, "w", encoding="utf-8") as f:
            json.dump({
                    "time": datetime.now(timezone.utc).isoformat(),
                    "fraud_alerts_5m":df_velocity_5m.count() + df_volume_5m.count(),
                }, f, indent=4)
                    
        with open(METRICS_AMOUNT_BY_TYPE_FILE, "w", encoding="utf-8") as f:
            json.dump({
                    "fraud_amount_by_transaction_type": amount_by_type_list
                }, f, indent=4)
            
        print(metrics)

    except Exception as e:
        print(f"Erreur : {e}")

    time.sleep(15) # 15 second