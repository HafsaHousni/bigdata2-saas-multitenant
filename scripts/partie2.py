import json
import time
from common import get_spark

spark = get_spark("Partie2-RDD")
sc = spark.sparkContext
PATH = "s3a://lake/bronze/history/orders_history.jsonl"

start = time.time()
raw = sc.textFile(PATH)                                         # transformation
orders = raw.map(json.loads)                                    # transformation
delivered = orders.filter(lambda o: o["status"] == "DELIVERED")  # transformation
delivered.cache()

# (ville, (somme, nombre)) en un seul passage
stats = (delivered
         .map(lambda o: (o["city"], (float(o["amount_mad"]), 1)))
         .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])))  # shuffle

ca = stats.mapValues(lambda s: s[0])
print("\n--- Chiffre d'affaires et panier moyen par ville ---")
for city, (total, n) in sorted(stats.collect(), key=lambda x: -x[1][0]):  # action
    print(f"{city:<15} CA={total:>14.2f}  commandes={n:>7}  panier={total / n:>8.2f}")
print(f"Temps RDD : {time.time() - start:.2f} s")

top5 = (delivered
        .map(lambda o: (o["restaurant_id"], 1))
        .reduceByKey(lambda a, b: a + b)
        .takeOrdered(5, key=lambda x: -x[1]))                    # action
print("\n--- Top 5 restaurants (commandes livrees) ---")
for rid, n in top5:
    print(rid, n)

print("\n--- Lineage ---")
print(ca.toDebugString().decode())
input("Capturez le DAG sur http://localhost:4040, puis Entree...")
spark.stop()
