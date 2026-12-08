import os, time, json
from pyspark.sql import SparkSession, functions as F, types as T

BOOTSTRAP   = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC_RAW   = os.environ.get("TOPIC_TRAFFIC_RAW", "traffic.raw")
TOPIC_OUT   = os.environ.get("TOPIC_TRAFFIC_METRICS", "traffic.metrics")
TOPIC_STATS = os.environ.get("TOPIC_SYSTEM_STATS", "system.stats")
WIN         = os.environ.get("WINDOW_LENGTH", "10 seconds")
SLIDE       = os.environ.get("WINDOW_SLIDE", "5 seconds")
WATERMARK   = os.environ.get("WATERMARK_DELAY", "2 seconds")
TRIGGER     = os.environ.get("TRIGGER_INTERVAL", "2 seconds")
RUN_ID      = os.environ.get("RUN_ID", "unknown")
CHECKPOINT  = os.environ.get("CHECKPOINT_DIR", "/tmp/checkpoints/metrics")

spark = SparkSession.builder.appName("akillikavsak-metrics").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# traffic.raw şeması (docs/message-contract.md ile birebir aynı)
raw_schema = T.StructType([
    T.StructField("run_id", T.StringType()), T.StructField("seq", T.LongType()),
    T.StructField("sim_time", T.DoubleType()), T.StructField("produced_at", T.DoubleType()),
    T.StructField("tls_id", T.StringType()), T.StructField("approach", T.StringType()),
    T.StructField("approach_group", T.StringType()), T.StructField("lane_id", T.StringType()),
    T.StructField("queue", T.IntegerType()), T.StructField("waiting_time", T.DoubleType()),
    T.StructField("mean_speed", T.DoubleType()), T.StructField("occupancy", T.DoubleType()),
    T.StructField("veh_count", T.IntegerType()), T.StructField("current_program", T.StringType()),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", BOOTSTRAP)
       .option("subscribe", TOPIC_RAW)
       .option("startingOffsets", "latest")
       .option("failOnDataLoss", "false")
       .load()
       .select(F.from_json(F.col("value").cast("string"), raw_schema).alias("m"))
       .select("m.*")
       # Olay zamanı = gerçek saat (produced_at). sim_time kullanılmaz:
       # her koşuda 0'dan başladığı için watermark yeni koşunun verisini atardı.
       .withColumn("event_time", F.col("produced_at").cast("timestamp")))

metrics = (raw.withWatermark("event_time", WATERMARK)
           .groupBy(F.window("event_time", WIN, SLIDE), "run_id", "tls_id", "approach_group")
           .agg(F.avg("queue").alias("avg_queue"),
                F.max("queue").alias("max_queue"),
                F.avg("waiting_time").alias("avg_wait"),
                F.avg("mean_speed").alias("avg_speed"),          # null değerler avg'ye katılmaz
                F.avg("occupancy").alias("avg_occupancy"),
                F.count(F.lit(1)).alias("records"),
                F.max("produced_at").alias("max_produced_at"))
           .select("run_id", "tls_id", "approach_group",
                   F.col("window.start").cast("double").alias("window_start"),
                   F.col("window.end").cast("double").alias("window_end"),
                   "avg_queue", "max_queue", "avg_wait", "avg_speed", "avg_occupancy",
                   "records", "max_produced_at"))
query = (metrics
         .select(F.col("tls_id").alias("key"), F.to_json(F.struct(*metrics.columns)).alias("value"))
         .writeStream.format("kafka")
         .option("kafka.bootstrap.servers", BOOTSTRAP)
         .option("topic", TOPIC_OUT)
         .option("checkpointLocation", CHECKPOINT)
         .outputMode("append")
         .trigger(processingTime=TRIGGER)
         .start())

# system.stats: her mikro-batch'in ilerleme bilgisini Kafka'ya yaz (raporda "işlenen kayıt/saniye")
last_batch = -1
while query.isActive:
    p = query.lastProgress
    if p and p["batchId"] != last_batch:
        last_batch = p["batchId"]
        stat = {"run_id": RUN_ID, "batch_id": p["batchId"],
                "num_input_rows": p.get("numInputRows", 0),
                "input_rows_per_second": float(p.get("inputRowsPerSecond") or 0.0),
                "processed_rows_per_second": float(p.get("processedRowsPerSecond") or 0.0),
                "batch_duration_ms": int(p.get("durationMs", {}).get("triggerExecution", 0)),
                "recorded_at": time.time()}
        (spark.createDataFrame([(json.dumps(stat),)], ["value"])
              .write.format("kafka")
              .option("kafka.bootstrap.servers", BOOTSTRAP)
              .option("topic", TOPIC_STATS).save())
    time.sleep(1)
query.awaitTermination()