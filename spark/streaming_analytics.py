"""
Job Spark Streaming - Traitement quasi temps réel des événements Kafka
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, sum, count, avg
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType, ArrayType
import os

KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
HDFS_STREAMING = '../hdfs/ecommerce/streaming'

def create_spark_session():
    """Créer session Spark avec support streaming"""
    return SparkSession.builder \
        .appName("ShopNow+ Streaming") \
        .config("spark.sql.streaming.checkpointLocation", "../checkpoints") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()

# Schémas pour les événements
commande_schema = StructType([
    StructField("type", StringType()),
    StructField("id_commande", StringType()),
    StructField("id_client", StringType()),
    StructField("items", ArrayType(StructType([
        StructField("id_produit", StringType()),
        StructField("quantite", IntegerType()),
        StructField("prix", DoubleType())
    ]))),
    StructField("total_ht", DoubleType()),
    StructField("total_ttc", DoubleType()),
    StructField("timestamp", TimestampType())
])

def process_real_time_sales(spark):
    """Traiter le CA en temps réel depuis Kafka"""
    print("Démarrage streaming Kafka -> topic 'commandes'")
    
    # Lire depuis Kafka
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", "commandes") \
        .option("startingOffsets", "latest") \
        .load()
    
    # Parser JSON
    commandes_df = df.select(
        from_json(col("value").cast("string"), commande_schema).alias("data")
    ).select("data.*")
    
    # Agrégation par fenêtre de 1 minute
    ca_par_minute = commandes_df \
        .withWatermark("timestamp", "10 minutes") \
        .groupBy(window(col("timestamp"), "1 minute")) \
        .agg(
            count("id_commande").alias("nb_commandes"),
            sum("total_ttc").alias("ca_ttc"),
            avg("total_ttc").alias("panier_moyen")
        )
    
    # Afficher en console
    query = ca_par_minute.writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", False) \
        .start()
    
    query.awaitTermination()

def main():
    """Point d'entrée streaming"""
    print("="*60)
    print("ShopNow+ - Streaming Analytics Spark")
    print("="*60)
    print("\nPrérequis:")
    print("- Kafka démarré (localhost:9092)")
    print("- Topics créés (commandes, paiements, stocks)")
    print("- Producteur actif envoyant des événements\n")
    
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    try:
        process_real_time_sales(spark)
    except KeyboardInterrupt:
        print("\n\nArrêt du streaming")
    except Exception as e:
        print(f"\nErreur: {e}")
        print("\nAssurez-vous que Kafka est accessible et que le package spark-sql-kafka est installé:")
        print("  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.x.x streaming_analytics.py")
    finally:
        spark.stop()

if __name__ == '__main__':
    main()
