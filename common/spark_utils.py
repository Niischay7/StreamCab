"""SparkSession factory + helpers shared by the Spark Structured Streaming stages."""
import json
import os
import sys
import time

KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
JAVA_HOME = os.environ.get("JAVA_HOME") or "/opt/homebrew/opt/openjdk@17"


def build_spark(app_name, slots, driver_mem="1g"):
    os.environ["JAVA_HOME"] = JAVA_HOME
    os.environ["PATH"] = os.path.join(JAVA_HOME, "bin") + os.pathsep + os.environ.get("PATH", "")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ["PYSPARK_SUBMIT_ARGS"] = (f"--driver-memory {driver_mem} --packages {KAFKA_PKG} pyspark-shell")
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master(f"local[{slots}]").appName(app_name)
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.driver.host", "127.0.0.1")
             .config("spark.driver.bindAddress", "127.0.0.1")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_kafka(spark, cfg, topic, group_label, start="earliest"):
    r = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", cfg["kafka_bootstrap"])
         .option("subscribe", topic)
         .option("startingOffsets", start)
         .option("failOnDataLoss", "false")
         .option("kafka.group.id", f"{group_label}")   # visible consumer group name (offsets are tracked by Spark's checkpoint)
         )
    mo = cfg.get("max_offsets_per_trigger")
    if mo:
        r = r.option("maxOffsetsPerTrigger", int(mo))
    return r.load()


class JsonlLog:
    def __init__(self, path):
        self.f = open(path, "a", buffering=1)

    def write(self, obj):
        self.f.write(json.dumps(obj) + "\n")

    def close(self):
        self.f.close()


def mark(run_dir, name, content=""):
    with open(os.path.join(run_dir, name), "w") as f:
        f.write(content or str(time.time()))
