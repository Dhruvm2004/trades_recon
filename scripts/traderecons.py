from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder \
    .appName("TradeRecon") \
    .config("spark.jars", r"C:/Users/Dhruv mehta/Desktop/jdbc-drivers/postgresql-42.7.8.jar") \
    .getOrCreate()


db_url = "jdbc:postgresql://localhost:5432/tradesdb"
db_user = "postgres"
db_password = "pass@123"
db_driver = "org.postgresql.Driver"

try:
    
    df = spark.read.format("jdbc") \
        .option("url", db_url) \
        .option("dbtable", "public.stock_trades") \
        .option("user", db_user) \
        .option("password", db_password) \
        .option("driver", db_driver) \
        .load()
    df.show(5)
    print("Database connection successful!")
except Exception as e:
    print("Database connection failed:", e)

booked = spark.read.csv(r"datasets\financial_trans.csv", header=True, inferSchema=True)
executed = spark.read.csv(r"datasets\stock_trades.csv", header=True, inferSchema=True)

print("CSV data preview:")
booked.show(5)
executed.show(5)


booked = booked.withColumn("quantity", col("quantity").cast("int")) \
               .withColumn("price", col("price").cast("double"))

executed = executed.withColumn("quantity_executed", col("quantity_executed").cast("int")) \
                   .withColumn("price_executed", col("price_executed").cast("double"))


booked.write.format("jdbc") \
    .option("url", db_url) \
    .option("dbtable", "public.financial_trans") \
    .option("user", db_user) \
    .option("password", db_password) \
    .option("driver", db_driver) \
    .option("truncate", "true") \
    .mode("overwrite") \
    .save()

executed.write.format("jdbc") \
    .option("url", db_url) \
    .option("dbtable", "public.stock_trades") \
    .option("user", db_user) \
    .option("password", db_password) \
    .option("driver", db_driver) \
    .option("truncate", "true") \
    .mode("overwrite") \
    .save()

print("CSV data successfully written into Postgres tables!")


booked_df = spark.read.format("jdbc") \
    .option("url", db_url) \
    .option("dbtable", "public.financial_trans") \
    .option("user", db_user) \
    .option("password", db_password) \
    .option("driver", db_driver) \
    .load()

executed_df = spark.read.format("jdbc") \
    .option("url", db_url) \
    .option("dbtable", "public.stock_trades") \
    .option("user", db_user) \
    .option("password", db_password) \
    .option("driver", db_driver) \
    .load()


recon_raw = booked_df.join(
    executed_df,
    on="transaction_id",    
    how="outer"
)


recon = recon_raw.select(
    col("transaction_id"),
    col("quantity"),
    col("price"),
    col("quantity_executed"),
    col("price_executed")
).withColumn(
    "status",
    when(
        (col("quantity") == col("quantity_executed")) &
        (col("price") == col("price_executed")),
        "Matched"
    ).otherwise("Mismatched")
)

print("🔹 Reconciliation result:")
recon.show(10)


recon.write.format("jdbc") \
    .option("url", db_url) \
    .option("dbtable", "public.trade_reconciliation") \
    .option("user", db_user) \
    .option("password", db_password) \
    .option("driver", db_driver) \
    .option("truncate", "true") \
    .mode("overwrite") \
    .save()

print("Reconciliation results written to Postgres (table: trade_reconciliation)!")
print("Recon result preview")
recon.show(20, truncate=False)
summary_df=recon.groupBy("status").agg(count("*").alias("count"))
summary_df.show()