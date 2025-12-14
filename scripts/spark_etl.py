import os

os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["hadoop.home.dir"] = r"C:\hadoop"
os.environ["PATH"] += os.pathsep + r"C:\hadoop\bin"


from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql. types import *
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, min, max, sum, avg, round,
    year, month, dayofmonth, hour, dayofweek,
    to_timestamp, countDistinct, desc
)

# 1. CRÉER SESSION SPARK
print("🚀 Démarrage de Spark...")
spark = SparkSession.builder \
    .appName("ProjetBI") \
    .config("spark.driver.memory", "4g") \
    .config("spark.hadoop.io.native.lib.available", "false") \
    .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem") \
    .config("spark.hadoop.fs.file.impl.disable.cache", "true") \
    .config("spark.hadoop.fs.permissions.enabled", "false") \
    .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "1") \
    .config("spark.hadoop.mapreduce.fileoutputcommitter.cleanup.skipped", "true") \
    .config("spark.sql.warehouse.dir", "file:///C:/tmp/spark-warehouse") \
    .getOrCreate()



spark.sparkContext.setLogLevel("ERROR")

# 2. CHARGER LES DONNÉES
print("📂 Chargement des données...")
df = spark.read.csv(
    "data/raw/online_retail.csv",
    header=True,
    inferSchema=True
)

print(f"✅ {df.count()} lignes chargées")
df.printSchema()

# 3. NETTOYAGE
print("\n🧹 Nettoyage des données...")

# Renommer les colonnes
df_clean = df.withColumnRenamed("Invoice", "invoice") \
             .withColumnRenamed("StockCode", "stock_code") \
             .withColumnRenamed("Description", "description") \
             .withColumnRenamed("Quantity", "quantity") \
             .withColumnRenamed("InvoiceDate", "invoice_date") \
             .withColumnRenamed("Price", "price") \
             .withColumnRenamed("Customer ID", "customer_id") \
             .withColumnRenamed("Country", "country")

# Supprimer les nulls et valeurs négatives
df_clean = df_clean.filter(
    (col("customer_id").isNotNull()) &
    (col("quantity") > 0) &
    (col("price") > 0) &
    (col("invoice").isNotNull())
)

# Supprimer les retours (Invoice commence par 'C')
df_clean = df_clean.filter(~col("invoice").startswith("C"))

# Calculer le montant total
df_clean = df_clean.withColumn(
    "total_amount",
    round(col("quantity") * col("price"), 2)
)

# Convertir la date
df_clean = df_clean.withColumn(
    "invoice_date",
    to_timestamp(col("invoice_date"), "dd/MM/yyyy HH:mm")
)

# Extraire les composantes de date
df_clean = df_clean.withColumn("year", year("invoice_date")) \
                   .withColumn("month", month("invoice_date")) \
                   .withColumn("day", dayofmonth("invoice_date")) \
                   .withColumn("hour", hour("invoice_date")) \
                   .withColumn("day_of_week", dayofweek("invoice_date"))

print(f"✅ Nettoyage terminé : {df_clean.count()} lignes")

# 4. CRÉER LA TABLE DE FAITS
print("\n📊 Création de fact_sales...")
fact_sales = df_clean.select(
    "invoice",
    "stock_code",
    "customer_id",
    "invoice_date",
    "quantity",
    "price",
    "total_amount",
    "country",
    "year",
    "month",
    "day",
    "hour"
)

# 5. CRÉER DIMENSION PRODUITS
print("📦 Création de dim_products...")
dim_products = df_clean.select(
    "stock_code",
    "description"
).dropDuplicates(["stock_code"])

print(f"✅ {dim_products.count()} produits uniques")

# 6. CRÉER DIMENSION CLIENTS
print("👥 Création de dim_customers...")
dim_customers = df_clean.groupBy("customer_id", "country").agg(
    min("invoice_date").alias("first_purchase"),
    max("invoice_date").alias("last_purchase"),
    countDistinct("invoice").alias("total_orders"),
    sum("total_amount").alias("total_spent"),
    avg("total_amount").alias("avg_order_value")
)

print(f"✅ {dim_customers.count()} clients uniques")

# 7. ANALYTICS - VENTES PAR MOIS
print("📈 Création de sales_by_month...")
sales_by_month = df_clean. groupBy("year", "month").agg(
    sum("total_amount").alias("revenue"),
    countDistinct("invoice").alias("orders"),
    countDistinct("customer_id").alias("customers"),
    sum("quantity").alias("items_sold")
).orderBy("year", "month")

sales_by_month = sales_by_month.withColumn(
    "avg_basket",
    round(col("revenue") / col("orders"), 2)
)

# 8. ANALYTICS - VENTES PAR PAYS
print("🌍 Création de sales_by_country...")
sales_by_country = df_clean.groupBy("country").agg(
    sum("total_amount").alias("revenue"),
    countDistinct("invoice").alias("orders"),
    countDistinct("customer_id").alias("customers")
).orderBy(desc("revenue"))

# 9. ANALYTICS - TOP PRODUITS
print("🏆 Création de top_products...")
top_products = df_clean. groupBy("stock_code", "description").agg(
    sum("quantity").alias("quantity_sold"),
    sum("total_amount").alias("revenue"),
    countDistinct("customer_id").alias("customers")
).orderBy(desc("revenue")).limit(100)

# 10. SAUVEGARDER
print("\n💾 Sauvegarde des données...")

fact_sales.coalesce(1).write.csv("data/output/fact_sales", header=True, mode="overwrite")
dim_products.coalesce(1).write.csv("data/output/dim_products", header=True, mode="overwrite")
dim_customers.coalesce(1).write.csv("data/output/dim_customers", header=True, mode="overwrite")
sales_by_month.coalesce(1).write.csv("data/output/sales_by_month", header=True, mode="overwrite")
sales_by_country.coalesce(1).write.csv("data/output/sales_by_country", header=True, mode="overwrite")
top_products.coalesce(1).write.csv("data/output/top_products", header=True, mode="overwrite")

# 11. STATISTIQUES FINALES
print("\n" + "="*60)
print("📊 STATISTIQUES FINALES")
print("="*60)

total_revenue = df_clean.agg(sum("total_amount")).collect()[0][0]
total_orders = df_clean.select("invoice").distinct().count()
total_customers = df_clean.select("customer_id").distinct().count()
total_products = df_clean.select("stock_code").distinct().count()

print(f"💰 Chiffre d'affaires :  £{total_revenue:,.2f}")
print(f"📦 Nombre de commandes : {total_orders: ,}")
print(f"👥 Nombre de clients : {total_customers:,}")
print(f"🏷️  Nombre de produits : {total_products:,}")
print(f"🛒 Panier moyen : £{total_revenue/total_orders:,.2f}")

print("\n✅ ETL TERMINÉ !")
spark.stop()