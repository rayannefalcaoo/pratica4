from pyspark.sql import SparkSession
from pyspark.sql.functions import col

def main():
    # Configurar SparkSession com Iceberg
    spark = SparkSession.builder \
        .appName("Gold Brazil") \
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.local.type", "hadoop") \
        .config("spark.sql.catalog.local.warehouse", "data/warehouse") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .getOrCreate()

    # Ler Silver
    silver_df = spark.table("local.silver.airports")

    # Filtrar Brazil
    gold_df = silver_df.filter(col("country") == "Brazil")

    # Selecionar colunas principais
    gold_df = gold_df.select("airport_id", "name", "city", "country", "iata", "icao", "latitude", "longitude")

    # Gravar em Gold
    gold_df.writeTo("local.gold.airports_br").createOrReplace()

    spark.stop()
    print("Gold layer processada para Brazil.")

if __name__ == "__main__":
    main()