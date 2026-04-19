import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import avg, mean, stddev, col, count, sum, datediff, current_date, when, max
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, StringType, DoubleType
)
from pyspark.sql.window import Window

# ── Cross-platform output paths ──────────────────────────────
BASE_DIR   = os.path.join(os.getcwd(), "data")
PATH   = os.path.join(BASE_DIR, "output", "transactions")

# ── Spark Session ────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("big data analytics lab") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print("Spark session started successfully.")

# ============================================================
# DATASET — Simulated retail transactions across regions
# ============================================================
transactions = [
    (1,  "T001", "Alice",   "North", "Electronics", 899.99, 2, "2024-01-05 10:30:00", "credit_card"),
    (2,  "T002", "Bob",     "South", "Clothing",     45.00, 3, "2024-01-06 11:00:00", "cash"),
    (3,  "T003", "Charlie", "East",  "Electronics", 199.50, 1, "2024-01-06 14:20:00", "debit_card"),
    (4,  "T004", "Alice",   "North", "Food",          12.50, 5, "2024-01-07 09:15:00", "cash"),
    (5,  "T005", "David",   "West",  "Electronics", 450.00, 1, "2024-01-08 16:45:00", "credit_card"),
    (6,  "T006", "Eve",     "South", "Food",          22.00, 4, "2024-01-08 18:00:00", "credit_card"),
    (7,  "T007", "Frank",   "North", "Clothing",     75.00, 2, "2024-01-09 13:30:00", "debit_card"),
    (8,  "T008", "Grace",   "East",  "Food",          33.00, 3, "2024-01-10 10:00:00", "cash"),
    (9,  "T009", "Heidi",   "West",  "Electronics", 600.00, 1, "2024-02-01 12:00:00", "credit_card"),
    (10, "T010", "Ivan",    "South", "Clothing",    110.00, 2, "2024-02-02 15:30:00", "debit_card"),
    (11, "T011", "Alice",   "North", "Electronics", 250.00, 1, "2024-02-03 09:00:00", "credit_card"),
    (12, "T012", "Bob",     "South", "Food",         18.00, 6, "2024-02-04 17:00:00", "cash"),
    (13, "T013", "Charlie", "East",  "Clothing",     95.00, 1, "2024-02-05 11:45:00", "credit_card"),
    (14, "T014", "David",   "West",  "Food",          8.50, 2, "2024-02-06 08:30:00", "debit_card"),
    (15, "T015", "Eve",     "South", "Electronics", 320.00, 1, "2024-02-07 14:00:00", "credit_card"),
    (16, "T016", "Frank",   "North", "Food",         55.00, 3, "2024-03-01 10:15:00", "cash"),
    (17, "T017", "Grace",   "East",  "Electronics", 780.00, 2, "2024-03-02 16:00:00", "credit_card"),
    (18, "T018", "Heidi",   "West",  "Clothing",    200.00, 1, "2024-03-03 12:30:00", "debit_card"),
    (19, "T019", "Ivan",    "South", "Food",         40.00, 5, "2024-03-04 09:45:00", "cash"),
    (20, "T020", "Alice",   "North", "Electronics", 999.99, 1, "2024-03-05 11:00:00", "credit_card"),
]

schema = StructType([
    StructField("id",             IntegerType(), True),
    StructField("transaction_id", StringType(),  True),
    StructField("customer",       StringType(),  True),
    StructField("region",         StringType(),  True),
    StructField("category",       StringType(),  True),
    StructField("unit_price",     DoubleType(),  True),
    StructField("quantity",       IntegerType(), True),
    StructField("timestamp",      StringType(),  True),
    StructField("payment_method", StringType(),  True),
])

transaction_df = spark.createDataFrame(transactions, schema)

transaction_df.show()

# 1)

print()
print("=" * 55)
print("Part 1: Descriptive")
print("=" * 55)
print()

transaction_with_revenue_df = (
    transaction_df
    .withColumn("revenue", F.col("unit_price") * F.col("quantity")))

transaction_descriptive_df = transaction_with_revenue_df.groupBy("region").agg(F.max("unit_price"))

transaction_descriptive_df.show()

# 2)

print()
print("=" * 55)
print("Part 2: Diagnostic")
print("=" * 55)
print()

transaction_credit_card_df = transaction_with_revenue_df.filter(transaction_df.payment_method == "credit_card")

credit_card_avg = transaction_credit_card_df.select(avg("revenue")).collect()[0][0]
cash_avg = transaction_with_revenue_df.filter(transaction_df.payment_method == "cash").select(avg("revenue")).collect()[0][0]

print("credit card average: ", credit_card_avg)
print("cash average       : ", cash_avg)

# 3)

print()
print("=" * 55)
print("Part 3: Window Functions")
print("=" * 55)
print()

window = Window.partitionBy("customer").orderBy("timestamp")

transaction_window_function_df = (
    transaction_df
    .withColumn("prev_transaction_revenue", F.lag("payment_method").over(window)))

transaction_window_function_df.show()

# 4)

print()
print("=" * 55)
print("Part 4: Feature Engineering")
print("=" * 55)
print()

transaction_feature_engineering_df = transaction_with_revenue_df.withColumn("high_quantity", F.when(F.col("quantity") > 3, 1).otherwise(0))

transaction_feature_engineering_df.groupby("payment_method", "high_quantity").count().show()

# 5)

print()
print("=" * 55)
print("Part 5: Segmentation")
print("=" * 55)
print()

rfm_transaction_with_revenue_df = transaction_with_revenue_df.groupBy("customer").agg(
    datediff(current_date(), max("timestamp")).alias("recency"),
    count("*").alias("frequency"),
    sum("revenue").alias("monetary")
)

# Finding R score, F score, M score

rfm_df = rfm_transaction_with_revenue_df \
.withColumn("R_score",
    when(col("recency") <= 10, 5)
    .when(col("recency") <= 25, 4)
    .when(col("recency") <= 40, 3)
    .when(col("recency") <= 60, 2)
    .otherwise(1)
) \
.withColumn("F_score",
    when(col("frequency") >= 3, 5)
    .when(col("frequency") == 2, 3)
    .otherwise(1)
) \
.withColumn("M_score",
    when(col("monetary") >= 1000, 5)
    .when(col("monetary") >= 600, 4)
    .when(col("monetary") >= 300, 3)
    .when(col("monetary") >= 100, 2)
    .otherwise(1)
)

rfm_df = rfm_df.withColumn(
    "segment",
    when(col("M_score") >= 5, "High Value")
    .when(col("M_score") >= 3, "Loyal")
    .otherwise("Low Value")
)

rfm_df.groupBy("segment").count().show()

# 6)

print()
print("=" * 55)
print("Part 6: Anomaly Detection")
print("=" * 55)
print()

#compute mean and stddev

stats = transaction_with_revenue_df.select(
    mean("revenue").alias("mean"),
    stddev("revenue").alias("std")
).collect()[0]

mean_val = stats["mean"]
std_val = stats["std"]

# Count anomalies (2σ)

anomaly_2 = transaction_with_revenue_df.filter(
    (col("revenue") > mean_val + 2 * std_val) |
    (col("revenue") < mean_val - 2 * std_val)
).count()

# Count anomalies (1.5σ)

anomaly_15 = transaction_with_revenue_df.filter(
    (col("revenue") > mean_val + 1.5 * std_val) |
    (col("revenue") < mean_val - 1.5 * std_val)
).count()

# Results

print("2σ anomalies:", anomaly_2)
print("1.5σ anomalies:", anomaly_15)
print("More anomalies:", anomaly_15 - anomaly_2)

#transaction_with_revenue_df.select("value_column").orderBy("value_column").show()

# 7)

print()
print("=" * 55)
print("Part 7: Challenge")
print("=" * 55)
print()

region_health_score_df = transaction_with_revenue_df.groupBy("region").agg(
    sum("revenue").alias("total_revenue"),
    avg("revenue").alias("avg_order_value"),
    count("transaction_id").alias("transaction_count"))

region_health_score_df.show()


spark.stop()