import json
import time
import os
from kafka import KafkaProducer
from pyspark.sql import SparkSession

KAFKA_SERVER = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
print(f"Connecting to Kafka at: {KAFKA_SERVER}")

spark = SparkSession.builder \
    .appName("SoccerProducer") \
    .master("local[*]") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet(
    "/home/jovyan/work/outputs/prepared/matches_combined"
).orderBy("date")

rows = df.collect()
print(f"Loaded {len(rows)} matches. Starting producer...")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

TOPIC = "soccer-matches"
DELAY = 0.05

for i, row in enumerate(rows):
    message = {
        "season":          row["season"],
        "date":            str(row["date"]),
        "home_team":       row["home_team"],
        "away_team":       row["away_team"],
        "home_goals":      row["home_goals"],
        "away_goals":      row["away_goals"],
        "total_goals":     row["total_goals"],
        "goal_difference": row["goal_difference"],
        "result":          row["result"],
        "match_year":      row["match_year"],
    }
    producer.send(TOPIC, value=message)
    if i % 100 == 0:
        print(f"  Sent {i}/{len(rows)} messages...")
    time.sleep(DELAY)

producer.flush()
print(f"Done. Sent {len(rows)} messages to topic '{TOPIC}'.")
spark.stop()
