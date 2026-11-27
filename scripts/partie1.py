from common import get_spark

spark = get_spark("Partie1-Cluster")
sc = spark.sparkContext
print("Version Spark      :", spark.version)
print("Master             :", sc.master)
print("appName            :", sc.appName)
print("defaultParallelism :", sc.defaultParallelism)
# Petit job pour verifier que les executors repondent
print("Test somme         :", sc.parallelize(range(1000), 4).sum())
input("Captures (8080 et 4040), puis Entree pour quitter...")
spark.stop()
