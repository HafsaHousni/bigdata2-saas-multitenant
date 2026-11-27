from pyspark.sql import SparkSession


def get_spark(app_name):
    return (SparkSession.builder
            .appName(app_name)
            .master("spark://spark-master:7077")
            .config("spark.driver.host", "jupyter")
            .config("spark.cores.max", "4")
            .config("spark.scheduler.minRegisteredResourcesRatio", "1.0")
            .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
            .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
            .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .getOrCreate())
