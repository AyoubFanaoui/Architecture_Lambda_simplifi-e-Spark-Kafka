"""
Batch Layer - Traitement par lots des données historiques
Ce script traite l'intégralité du jeu de données pour calculer
le montant total des transactions par client.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as spark_sum, col

def main():
    # Création de la session Spark
    spark = SparkSession.builder \
        .appName("BatchLayer") \
        .master("spark://spark-master:7077") \
        .getOrCreate()
    
    # Configuration pour gérer les petits fichiers
    spark.conf.set("spark.sql.files.ignoreCorruptFiles", "true")
    
    try:
        # Lecture du fichier JSON source
        df = spark.read.json("app/datasets/transactions.json")
        
        # Affichage du schéma pour vérification
        print("Schéma des données:")
        df.printSchema()
        
        # Affichage des premières lignes
        print("\nPremières transactions:")
        df.show()
        
        # Agrégation : calcul du montant total par client
        batch_view = df.groupBy("customer") \
            .agg(spark_sum("amount").alias("total_amount")) \
            .orderBy("customer")
        
        # Affichage des résultats
        print("\nVue Batch - Montants totaux par client:")
        batch_view.show()
        
        # Écriture des résultats dans le répertoire de sortie
        batch_view.coalesce(1).write \
            .mode("overwrite") \
            .json("app/batch_output")
        
        print("\n✓ Batch View générée avec succès dans app/batch_output")
        
    except Exception as e:
        print(f"Erreur lors du traitement batch: {e}")
        raise
    
    finally:
        spark.stop()

if __name__ == "__main__":
    main()

