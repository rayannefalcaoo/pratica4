from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import IntegerType, FloatType, StringType

def main():
    # Configurar SparkSession com Iceberg
    spark = SparkSession.builder \
        .appName("Silver Iceberg") \
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.local.type", "hadoop") \
        .config("spark.sql.catalog.local.warehouse", "data/warehouse") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .getOrCreate()

    # Ler dados Bronze em Parquet
    bronze_df = spark.read.parquet("data/bronze/airports/*/*")

    # Converter tipos
    silver_df = bronze_df \
        .withColumn("airport_id", col("airport_id").cast(IntegerType())) \
        .withColumn("latitude", col("latitude").cast(FloatType())) \
        .withColumn("longitude", col("longitude").cast(FloatType())) \
        .withColumn("altitude", col("altitude").cast(FloatType())) \
        .withColumn("name", col("name").cast(StringType())) \
        .withColumn("city", col("city").cast(StringType())) \
        .withColumn("country", col("country").cast(StringType())) \
        .withColumn("iata", col("iata").cast(StringType())) \
        .withColumn("icao", col("icao").cast(StringType())) \
        .withColumn("type", col("type").cast(StringType())) \
        .withColumn("source", col("source").cast(StringType()))

    # Filtrar
    silver_df = silver_df.filter(col("airport_id").isNotNull()) \
                         .filter(col("type") == "airport")

    # Deduplicar por airport_id
    silver_df = silver_df.dropDuplicates(["airport_id"])

    # Gravar em Iceberg
    silver_df.writeTo("local.silver.airports").createOrReplace()

    spark.stop()
    print("Silver layer processada.")

if __name__ == "__main__":
    main()