from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, to_json, struct, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, IntegerType

from configs import kafka_config


spark = SparkSession.builder \
    .appName("KafkaReadAndAlerts") \
    .master("local[*]") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5") \
    .getOrCreate()


spark.sparkContext.setLogLevel("WARN")


schema = StructType([
    StructField("sensor_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("temperature", DoubleType()),
    StructField("humidity", DoubleType())
])


df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", ",".join(kafka_config["bootstrap_servers"])) \
    .option("subscribe", "ola_building_sensors") \
    .option("kafka.security.protocol", kafka_config["security_protocol"]) \
    .option("kafka.sasl.mechanism", kafka_config["sasl_mechanism"]) \
    .option("kafka.sasl.jaas.config",
            f"org.apache.kafka.common.security.plain.PlainLoginModule required username='{kafka_config['username']}' password='{kafka_config['password']}';") \
    .option("failOnDataLoss", "false") \
    .load()







json_df = df.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema).alias("data")) \
    .select(
        col("data.sensor_id"),
        col("data.temperature"),
        col("data.humidity"),
        col("data.timestamp").cast(TimestampType()).alias("timestamp")
    )


agg_df = json_df \
    .withWatermark("timestamp", "10 seconds") \
    .groupBy(window("timestamp", "1 minute", "30 seconds")) \
    .agg(
        {"temperature": "avg", "humidity": "avg"}
    ) \
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("avg(temperature)").alias("avg_temperature"),
        col("avg(humidity)").alias("avg_humidity")
    )


alerts_schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("humidity_min", DoubleType(), True),
    StructField("humidity_max", DoubleType(), True),
    StructField("temperature_min", DoubleType(), True),
    StructField("temperature_max", DoubleType(), True),
    StructField("code", IntegerType(), True),
    StructField("message", StringType(), True),
])

alerts_df = spark.read.csv("alerts_conditions.csv", header=True, schema=alerts_schema)

alerts_df.createOrReplaceTempView("alerts")
agg_df.createOrReplaceTempView("agg")


alerts_condition_sql = """
SELECT
    a.window_start,
    a.window_end,
    round(a.avg_temperature, 2) as avg_temperature,
    round(a.avg_humidity, 2) as avg_humidity,
    al.code,
    al.message
FROM agg a
JOIN alerts al
ON (
    (al.temperature_min != -999 AND al.temperature_max != -999 AND a.avg_temperature BETWEEN al.temperature_min AND al.temperature_max)
    OR
    (al.humidity_min != -999 AND al.humidity_max != -999 AND a.avg_humidity BETWEEN al.humidity_min AND al.humidity_max)
)
"""

alerted_df = spark.sql(alerts_condition_sql)


alerts_out_df = alerted_df.select(
    to_json(struct(
        col("window_start").alias("start"),
        col("window_end").alias("end")
    )).alias("window"),
    col("avg_temperature").alias("t_avg"),
    col("avg_humidity").alias("h_avg"),
    col("code").cast(StringType()),
    col("message"),
    current_timestamp().alias("timestamp")
)

final_alerts_df = alerts_out_df.select(
    to_json(struct(
        col("window").alias("window"),
        col("t_avg"),
        col("h_avg"),
        col("code"),
        col("message"),
        col("timestamp")
    )).alias("value"),
    col("code")
)


temp_alerts_df = final_alerts_df.filter("code IN ('103', '104')").drop("code")
hum_alerts_df = final_alerts_df.filter("code IN ('101', '102')").drop("code")


console_temp = temp_alerts_df.writeStream \
    .format("console") \
    .option("truncate", False) \
    .outputMode("append") \
    .start()

console_hum = hum_alerts_df.writeStream \
    .format("console") \
    .option("truncate", False) \
    .outputMode("append") \
    .start()


query_temp = temp_alerts_df.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"]) \
    .option("topic", "ola_temperature_alerts") \
    .option("kafka.security.protocol", kafka_config["security_protocol"]) \
    .option("kafka.sasl.mechanism", kafka_config["sasl_mechanism"]) \
    .option("kafka.sasl.jaas.config",
            f"org.apache.kafka.common.security.plain.PlainLoginModule required username='{kafka_config['username']}' password='{kafka_config['password']}';") \
    .option("checkpointLocation", "/tmp/checkpoint_temp") \
    .outputMode("append") \
    .start()

query_hum = hum_alerts_df.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"]) \
    .option("topic", "ola_humidity_alerts") \
    .option("kafka.security.protocol", kafka_config["security_protocol"]) \
    .option("kafka.sasl.mechanism", kafka_config["sasl_mechanism"]) \
    .option("kafka.sasl.jaas.config",
            f"org.apache.kafka.common.security.plain.PlainLoginModule required username='{kafka_config['username']}' password='{kafka_config['password']}';") \
    .option("checkpointLocation", "/tmp/checkpoint_hum") \
    .outputMode("append") \
    .start()


console_temp.awaitTermination()
console_hum.awaitTermination()
query_temp.awaitTermination()
query_hum.awaitTermination()
