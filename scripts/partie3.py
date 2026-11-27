import time
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType,
                               IntegerType, TimestampType)
from common import get_spark

spark = get_spark("Partie3-DataFrames")
BASE = "s3a://lake/bronze/history/"

order_schema = StructType([
    StructField("order_id", StringType()),
    StructField("restaurant_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("city", StringType()),
    StructField("status", StringType()),
    StructField("amount_mad", DoubleType()),
    StructField("items_count", IntegerType()),
    StructField("distance_km", DoubleType()),
    StructField("courier_id", StringType()),
    StructField("event_time", TimestampType()),
])
# A VERIFIER : les noms doivent correspondre a votre restaurants.json
resto_schema = StructType([
    StructField("restaurant_id", StringType()),
    StructField("name", StringType()),
    StructField("city", StringType()),
    StructField("category", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
])

orders = spark.read.schema(order_schema).json(BASE + "orders_history.jsonl")
with open("/work/data/restaurants.json", encoding="utf-8") as f:
    is_array = f.read().lstrip().startswith("[")
restos = (spark.read.schema(resto_schema)
          .option("multiLine", is_array)
          .json(BASE + "restaurants.json"))
assert restos.filter("restaurant_id is not null").count() > 0, \
    "Schema restaurants incorrect : verifiez les noms des champs"

# 1) API DataFrame
start = time.time()
(orders.filter(F.col("status") == "DELIVERED")
 .groupBy("city")
 .agg(F.round(F.sum("amount_mad"), 2).alias("ca"),
      F.round(F.avg("amount_mad"), 2).alias("panier_moyen"))
 .orderBy(F.desc("ca")).show(50, False))
print(f"Temps DataFrame : {time.time() - start:.2f} s")

# 2) SQL
orders.createOrReplaceTempView("orders")
start = time.time()
spark.sql("""
    SELECT city, ROUND(SUM(amount_mad), 2) AS ca,
           ROUND(AVG(amount_mad), 2) AS panier_moyen
    FROM orders WHERE status = 'DELIVERED'
    GROUP BY city ORDER BY ca DESC
""").show(50, False)
print(f"Temps SQL : {time.time() - start:.2f} s")

# 3) Jointure (la ville du restaurant est retiree pour eviter l'ambiguite)
joined = orders.filter(F.col("status") == "DELIVERED").join(
    restos.drop("city"), "restaurant_id", "left").fillna({"category": "inconnu"})
by_cat = (joined.groupBy("city", "category")
          .agg(F.round(F.sum("amount_mad"), 2).alias("ca"))
          .orderBy("city", F.desc("ca")))
by_cat.show(100, False)


# 4) UDF contre when/otherwise
def band(d):
    if d is None:
        return None
    if d < 2:
        return "court"
    return "moyen" if d <= 5 else "long"


distance_band_udf = F.udf(band, StringType())
d = F.col("distance_km")
native = (F.when(d < 2, "court").when(d <= 5, "moyen")
          .when(d > 5, "long"))

for label, col in [("UDF", distance_band_udf(d)), ("when/otherwise", native)]:
    start = time.time()
    # format noop : calcule toutes les colonnes sans rien ecrire
    orders.withColumn("distance_band", col).write.format("noop").mode("overwrite").save()
    print(f"{label} : {time.time() - start:.2f} s")

# 5) Nettoyage + Parquet partitionne
clean = (orders
         .dropna(subset=["order_id", "status", "city", "event_time"])
         .filter((F.col("amount_mad") >= 0) & (F.col("distance_km") >= 0))
         .dropDuplicates(["order_id", "status"])
         .withColumn("distance_band", native))
print("Lignes brutes :", orders.count(), "| nettoyees :", clean.count())
(clean.write.mode("overwrite").partitionBy("city")
 .parquet("s3a://lake/silver/orders_history/"))

# 6) Plans d'execution
joined.explain(True)
by_cat.explain(True)
input("Capturez Spark UI (http://localhost:4040), puis Entree...")
spark.stop()
