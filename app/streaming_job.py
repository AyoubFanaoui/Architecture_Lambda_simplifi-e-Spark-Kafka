"""
Speed Layer - Traitement en temps réel des données de streaming
Ce script lit les nouvelles transactions depuis Kafka et met à jour
les agrégations en temps réel.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, sum as spark_sum
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

def main():
    # Création de la session Spark avec support streaming
    spark = SparkSession.builder \
        .appName("SpeedLayer") \
        .master("spark://spark-master:7077") \
        .config("spark.sql.streaming.checkpointLocation", "app/checkpoint") \
        .getOrCreate()
    
    # Définition du schéma pour parser les messages JSON
    schema = StructType([
        StructField("customer", StringType(), True),
        StructField("amount", IntegerType(), True)
    ])
    
    try:
        # Lecture du flux Kafka
        kafka_df = spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "broker:9092") \
            .option("subscribe", "transactions") \
            .option("startingOffsets", "latest") \
            .load()
        
        # Parsing des messages JSON
        transactions_df = kafka_df.select(
            from_json(col("value").cast("string"), schema).alias("data")
        ).select("data.*")
        
        # Agrégation en temps réel par client
        streaming_view = transactions_df.groupBy("customer") \
            .agg(spark_sum("amount").alias("total_amount")) \
            .orderBy("customer")
        
        # Affichage des résultats en continu (mode complete)
        query = streaming_view.writeStream \
            .outputMode("complete") \
            .format("console") \
            .option("truncate", "false") \
            .start()
        
        print("✓ Speed Layer démarrée - En attente de messages depuis Kafka...")
        print("Envoyez des messages au topic 'transactions' pour voir les agrégations en temps réel")
        
        # Attente de la fin du streaming
        query.awaitTermination()
        
    except Exception as e:
        print(f"Erreur lors du traitement streaming: {e}")
        raise
    
    finally:
        spark.stop()

if __name__ == "__main__":
    main()

