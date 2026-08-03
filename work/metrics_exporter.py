import json
import time
from datetime import datetime, timezone

from sparkSession import create_spark_session

spark = create_spark_session()

METRICS_FILE = "/tmp/waveguard_metrics.json"
ALERTS_FILE = "/tmp/waveguard_alerts.json"

history = []
history_alerts = []

while True:
    try:
        df_velocity = spark.read.parquet("s3a://waveguard/velocity")
        df_volume = spark.read.parquet("s3a://waveguard/volume")

        velocity_count = df_velocity.count()
        volume_count = df_volume.count()
        
        alerts_by_region = (
            df_velocity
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
        
        print("Velocity :", df_velocity.count())
        print("Volume :", df_volume.count())

        df_velocity.show()
        df_volume.show()

        top_fraudster = "N/A"

        if velocity_count > 0:
            top_fraudster = (
                df_velocity
                .groupBy("sender_id")
                .count()
                .orderBy("count", ascending=False)
                .first()["sender_id"]
            )

        metrics = {
            "time": datetime.now(timezone.utc).isoformat(),
            "velocity_alerts": velocity_count,
            "volume_alerts": volume_count,
            "transactions_per_minute": velocity_count + volume_count,
            "top_fraudster": top_fraudster
        }

        history.append(metrics)
        history = history[-100:]

        with open(METRICS_FILE, "w", encoding="utf-8") as f:
            json.dump(history, f, indent=4)
            
        history_alerts.append(alerts_list)
        history_alerts = history_alerts[-100:]
        with open(ALERTS_FILE, "w", encoding="utf-8") as f:
            json.dump(history_alerts, f, indent=4)

        print(metrics)

    except Exception as e:
        print(f"Erreur : {e}")

    time.sleep(15) #