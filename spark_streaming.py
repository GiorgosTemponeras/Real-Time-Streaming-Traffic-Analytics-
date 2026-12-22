from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, count, max, min
from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType

# 1. Ορισμός του Schema (Ακριβώς όπως δόθηκε στο template)
schema = StructType() \
    .add("name", StringType()) \
    .add("dn", IntegerType()) \
    .add("orig", StringType()) \
    .add("dest", StringType()) \
    .add("t", DoubleType()) \
    .add("link", StringType()) \
    .add("x", DoubleType()) \
    .add("s", DoubleType()) \
    .add("v", DoubleType())

# 2. Δημιουργία Spark Session με ρυθμίσεις για MongoDB
spark = SparkSession.builder \
    .appName("TrafficStreamingAnalysis") \
    .master("spark://spark-master:7077") \
    .config("spark.mongodb.write.connection.uri", "mongodb://mongo:27017/traffic") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 3. Ανάγνωση του Stream από το σωστό Topic
df = (
    spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "redpanda:9092") \
    .option("subscribe", "vehicle_positions") \
    .option("startingOffsets", "latest") \
    .load()
)

# 4. Parsing του JSON και Μετασχηματισμός
parsed = df.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema).alias("data")) \
    .select("data.*")

# Εναρμόνιση ονομάτων στηλών με την εκφώνηση της εργασίας (t -> time, v -> speed)
clean_df = parsed.withColumnRenamed("t", "time").withColumnRenamed("v", "speed")

# 5. Υπολογισμός Στατιστικών ανά Ακμή και Χρόνο + BONUS (vmax, vmin)
stats = clean_df.groupBy("time", "link") \
    .agg(
        count("*").alias("vcount"),
        avg("speed").alias("vspeed"),
        max("speed").alias("vmax"),     # BONUS: Μέγιστη ταχύτητα micro-batch
        min("speed").alias("vmin")      # BONUS: Ελάχιστη ταχύτητα micro-batch
    )

# 6. foreachBatch συναρτήσεις για την εγγραφή στη MongoDB
def write_raw_batch(batch_df, batch_id):
    batch_df.write.format("mongodb").mode("append").option("collection", "raw_data").save()

def write_stats_batch(batch_df, batch_id):
    batch_df.write.format("mongodb").mode("append").option("collection", "stats").save()

# 6α. Αποθήκευση στη MongoDB των αρχικών δεδομένων
query_raw = clean_df.writeStream \
    .outputMode("append") \
    .foreachBatch(write_raw_batch) \
    .option("checkpointLocation", "/tmp/spark-checkpoint-raw") \
    .start()

# 6β. Αποθήκευση στη MongoDB των επεξεργασμένων δεδομένων
query_stats = stats.writeStream \
    .outputMode("update") \
    .foreachBatch(write_stats_batch) \
    .option("checkpointLocation", "/tmp/spark-checkpoint-stats") \
    .start()

# Προβολή στην κονσόλα του container για εύκολο debugging
query_console = stats.writeStream \
    .format("console") \
    .outputMode("update") \
    .start()

spark.streams.awaitAnyTermination()