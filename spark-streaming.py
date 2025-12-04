from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.functions import sum as _sum
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, IntegerType

if __name__ == "__main__":
    # spark initialized
    spark = (
        SparkSession.builder
        .appName("ElectionAnalysis")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"
        )
        # ONLY Postgres here, no Kafka jars
        .config(
            "spark.jars",
            "/home/rheas/Voting_System/jars/postgresql-42.7.8.jar"
        )
        .config("spark.sql.adaptive.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # schema defined
    vote_schema = StructType([
        StructField("voter_id", StringType(), True),
        StructField("candidate_id", StringType(), True),
        StructField("voting_time", TimestampType(), True),
        StructField("voter_name", StringType(), True),
        StructField("party_affiliation", StringType(), True),
        StructField("biography", StringType(), True),
        StructField("campaign_platform", StringType(), True),
        StructField("photo_url", StringType(), True),
        StructField("candidate_name", StringType(), True),
        StructField("date_of_birth", StringType(), True),
        StructField("gender", StringType(), True),
        StructField("nationality", StringType(), True),
        StructField("registration_number", StringType(), True),
        StructField("address", StructType([
            StructField("street", StringType(), True),
            StructField("city", StringType(), True),
            StructField("state", StringType(), True),
            StructField("country", StringType(), True),
            StructField("postcode", StringType(), True)
        ]), True),
        StructField("email", StringType(), True),
        StructField("phone_number", StringType(), True),
        StructField("cell_number", StringType(), True),
        StructField("picture", StringType(), True),
        StructField("registered_age", IntegerType(), True),
        StructField("vote", IntegerType(), True)
    ])

    # Read from Kafka
    votes_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "votes_topic")
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr("CAST(value AS STRING)")
        .select(from_json(col("value"), vote_schema).alias("data"))
        .select("data.*")
    )

    # Cast + watermark
    votes_df = (
        votes_df
        .withColumn("voting_time", col("voting_time").cast(TimestampType()))
        .withColumn("vote", col("vote").cast(IntegerType()))
    )
    enriched_votes_df = votes_df.withWatermark("voting_time", "1 minute")

    # Aggregations
    votes_per_candidate = (
        enriched_votes_df
        .groupBy("candidate_id", "candidate_name", "party_affiliation", "photo_url")
        .agg(_sum("vote").alias("total_votes"))
    )

    turnout_by_location = (
        enriched_votes_df
        .groupBy("address.state")
        .count()
        .withColumnRenamed("count", "total_votes")
    )

    # --- foreachBatch writers ---

    def write_votes_per_candidate(batch_df, batch_id):
        (
            batch_df
            .selectExpr("to_json(struct(*)) AS value")
            .write
            .format("kafka")
            .option("kafka.bootstrap.servers", "localhost:9092")
            .option("topic", "aggregated_votes_per_candidate")
            .save()
        )

    def write_turnout_by_location(batch_df, batch_id):
        (
            batch_df
            .selectExpr("to_json(struct(*)) AS value")
            .write
            .format("kafka")
            .option("kafka.bootstrap.servers", "localhost:9092")
            .option("topic", "aggregated_turn_out_by_location")
            .save()
        )

    votes_per_candidate_query = (
        votes_per_candidate
        .writeStream
        .outputMode("update")  # ok with foreachBatch
        .foreachBatch(write_votes_per_candidate)
        .option("checkpointLocation", "/home/rheas/Voting_System/checkpoints/checkpoint1")
        .start()
    )

    turnout_by_location_query = (
        turnout_by_location
        .writeStream
        .outputMode("update")
        .foreachBatch(write_turnout_by_location)
        .option("checkpointLocation", "/home/rheas/Voting_System/checkpoints/checkpoint2")
        .start()
    )

    votes_per_candidate_query.awaitTermination()
    turnout_by_location_query.awaitTermination()
