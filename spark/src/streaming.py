from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType , TimestampType
from pyspark.sql.functions import from_json, col

BOOTSTRAP_SERVERS = "kafka:29092"
TOPIC = "event"

spark = (
    SparkSession.builder
    .appName("day0-kafka-spark-streaming")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = (
    StructType([
        StructField("eventTime", TimestampType(), True),
        StructField("userId", StringType(), True),
        StructField("type", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("sessionId", StringType(), True)
    ])
)

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

parsed = (
    raw.selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), schema).alias("data"))
    .select("data.*")
)

parsed.printSchema()

query = (
    parsed.writeStream
    .outputMode("append")
    .format("console")
    .option("truncate", "false")
    .start()
)

query.awaitTermination()
