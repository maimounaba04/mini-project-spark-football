import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType
)

KAFKA_SERVER = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
print(f"Connecting to Kafka at: {KAFKA_SERVER}")

spark = SparkSession.builder \
    .appName("SoccerStreaming") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("season",          StringType(),  True),
    StructField("date",            StringType(),  True),
    StructField("home_team",       StringType(),  True),
    StructField("away_team",       StringType(),  True),
    StructField("home_goals",      IntegerType(), True),
    StructField("away_goals",      IntegerType(), True),
    StructField("total_goals",     IntegerType(), True),
    StructField("goal_difference", IntegerType(), True),
    StructField("result",          StringType(),  True),
    StructField("match_year",      IntegerType(), True),
])

raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_SERVER) \
    .option("subscribe", "soccer-matches") \
    .option("startingOffsets", "earliest") \
    .load()

matches = raw_stream \
    .select(F.from_json(
        F.col("value").cast("string"), schema
    ).alias("data")) \
    .select("data.*") \
    .withColumn("date", F.to_timestamp("date")) \
    .withWatermark("date", "30 days")

goals_home = matches.select(F.col("home_team").alias("team"), F.col("home_goals").alias("goals"))
goals_away = matches.select(F.col("away_team").alias("team"), F.col("away_goals").alias("goals"))
goals_per_team = goals_home.union(goals_away) \
    .groupBy("team") \
    .agg(F.sum("goals").alias("total_goals")) \
    .orderBy("total_goals", ascending=False)

result_counts = matches \
    .groupBy("result") \
    .agg(F.count("*").alias("count"))

high_scoring = matches \
    .withColumn("is_high_scoring", F.when(F.col("total_goals") >= 4, 1).otherwise(0)) \
    .groupBy(F.window("date", "365 days", "180 days").alias("window")) \
    .agg(
        F.sum("is_high_scoring").alias("high_scoring_matches"),
        F.count("*").alias("total_matches")
    )

output_base = "/home/jovyan/work/outputs/streaming"
checkpoint  = "/home/jovyan/work/checkpoints"

q1 = goals_per_team.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .option("numRows", 20) \
    .option("checkpointLocation", f"{checkpoint}/goals_per_team") \
    .trigger(processingTime="10 seconds") \
    .start()

q2 = result_counts.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .option("checkpointLocation", f"{checkpoint}/result_counts") \
    .trigger(processingTime="10 seconds") \
    .start()

q3 = high_scoring.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", f"{output_base}/high_scoring") \
    .option("checkpointLocation", f"{checkpoint}/high_scoring") \
    .trigger(processingTime="10 seconds") \
    .start()

print("Streaming queries started. Running for 60 seconds...")
spark.streams.awaitAnyTermination(timeout=60)

q1.stop()
q2.stop()
q3.stop()
spark.stop()
print("Done.")
