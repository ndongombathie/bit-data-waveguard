import json
import time
from datetime import datetime, timezone

from sparkSession import create_spark_session

spark = create_spark_session()

METRICS_FILE = "/tmp/waveguard_metrics.json"

history = []

while True:
    try:
        df_velocity = spark.read.parquet("s3a://waveguard/velocity")
        df_volume = spark.read.parquet("s3a://waveguard/volume")

        velocity_count = df_velocity.count()
        volume_count = df_volume.count()
        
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

        print(metrics)

    except Exception as e:
        print(f"Erreur : {e}")

    time.sleep(15) #