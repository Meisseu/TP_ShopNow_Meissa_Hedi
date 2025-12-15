"""
Job Spark batch - Calcul indicateurs business depuis les données brutes HDFS
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, count, avg, max, min, desc, to_date, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
import os
from datetime import datetime

# Chemins HDFS (simulé local)
HDFS_BRUT = '../hdfs/ecommerce/brut'
HDFS_CURATED = '../hdfs/ecommerce/curated'

def create_spark_session():
    """Créer une session Spark"""
    return SparkSession.builder \
        .appName("ShopNow+ Analytics") \
        .config("spark.sql.warehouse.dir", "../spark-warehouse") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()

def load_events_json(spark, event_type):
    """Charger les événements bruts depuis HDFS"""
    path = os.path.join(HDFS_BRUT, event_type)
    
    if not os.path.exists(path):
        print(f"⚠️  Aucune donnée trouvée pour {event_type}")
        return None
    
    try:
        df = spark.read.json(path, multiLine=False)
        print(f"✓ {event_type}: {df.count()} événements chargés")
        return df
    except Exception as e:
        print(f"✗ Erreur chargement {event_type}: {e}")
        return None

def compute_sales_kpis(spark):
    """Calculer les KPIs ventes (CA, nombre commandes, panier moyen)"""
    print("\n=== KPIs Ventes ===")
    
    commandes_df = load_events_json(spark, 'commandes')
    
    if commandes_df is None or commandes_df.count() == 0:
        print("Aucune commande à analyser")
        return
    
    # Ajouter date
    commandes_df = commandes_df.withColumn('date', to_date(col('timestamp')))
    
    # Agrégations par jour
    ventes_par_jour = commandes_df.groupBy('date').agg(
        count('id_commande').alias('nb_commandes'),
        sum('total_ttc').alias('ca_ttc'),
        avg('total_ttc').alias('panier_moyen')
    ).orderBy('date')
    
    ventes_par_jour.show(truncate=False)
    
    # Sauvegarder en Parquet
    output_path = os.path.join(HDFS_CURATED, 'ventes')
    ventes_par_jour.write.mode('overwrite').partitionBy('date').parquet(output_path)
    print(f"✓ Sauvegardé dans {output_path}")
    
    # Stats globales
    print("\n--- Stats globales ---")
    total_ca = commandes_df.agg(sum('total_ttc')).collect()[0][0] or 0
    total_commandes = commandes_df.count()
    panier_moyen_global = total_ca / total_commandes if total_commandes > 0 else 0
    
    print(f"CA total: {total_ca:.2f} €")
    print(f"Commandes: {total_commandes}")
    print(f"Panier moyen: {panier_moyen_global:.2f} €")

def compute_product_stats(spark):
    """Top produits consultés et achetés"""
    print("\n=== Top Produits ===")
    
    # Produits consultés
    consultations_df = load_events_json(spark, 'catalogue')
    if consultations_df and consultations_df.count() > 0:
        top_vus = consultations_df.filter(col('type') == 'produit_consulte') \
            .groupBy('id_produit').count() \
            .orderBy(desc('count')) \
            .limit(10)
        
        print("\n--- Top 10 produits consultés ---")
        top_vus.show(truncate=False)
    
    # Produits achetés (depuis commandes)
    commandes_df = load_events_json(spark, 'commandes')
    if commandes_df and commandes_df.count() > 0:
        # Exploser items
        from pyspark.sql.functions import explode
        
        items_df = commandes_df.select(
            col('id_commande'),
            col('timestamp'),
            explode('items').alias('item')
        ).select(
            'id_commande',
            'timestamp',
            col('item.id_produit').alias('id_produit'),
            col('item.quantite').alias('quantite'),
            col('item.prix').alias('prix')
        )
        
        top_achetes = items_df.groupBy('id_produit').agg(
            sum('quantite').alias('quantite_vendue'),
            sum(col('quantite') * col('prix')).alias('ca_produit')
        ).orderBy(desc('quantite_vendue')).limit(10)
        
        print("\n--- Top 10 produits achetés ---")
        top_achetes.show(truncate=False)
        
        # Sauvegarder
        output_path = os.path.join(HDFS_CURATED, 'produits')
        top_achetes.write.mode('overwrite').parquet(output_path)
        print(f"✓ Sauvegardé dans {output_path}")

def compute_stock_alerts(spark):
    """Détection ruptures de stock et alertes"""
    print("\n=== Alertes Stock ===")
    
    stocks_df = load_events_json(spark, 'stocks')
    
    if stocks_df is None or stocks_df.count() == 0:
        print("Aucun mouvement de stock à analyser")
        return
    
    # Dernier état de stock par produit
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number
    
    window_spec = Window.partitionBy('id_produit').orderBy(desc('timestamp'))
    
    dernier_stock = stocks_df.withColumn('rank', row_number().over(window_spec)) \
        .filter(col('rank') == 1) \
        .select('id_produit', 'stock_apres', 'timestamp')
    
    # Alertes stock faible (<5) ou rupture (=0)
    alertes = dernier_stock.withColumn(
        'alerte',
        col('stock_apres').cast('int')
    ).filter(col('stock_apres') < 5)
    
    print("\n--- Produits en alerte stock ---")
    alertes.show(truncate=False)
    
    # Sauvegarder
    output_path = os.path.join(HDFS_CURATED, 'stocks')
    dernier_stock.write.mode('overwrite').parquet(output_path)
    print(f"✓ Sauvegardé dans {output_path}")
    
    # Règle métier: risque rupture si stock < 5
    nb_alertes = alertes.count()
    print(f"\n⚠️  {nb_alertes} produit(s) en alerte (stock < 5)")

def main():
    """Point d'entrée principal"""
    print("="*60)
    print("ShopNow+ - Batch Analytics Spark")
    print("="*60)
    
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    # Vérifier que HDFS brut existe
    if not os.path.exists(HDFS_BRUT):
        print(f"\n⚠️  Dossier {HDFS_BRUT} introuvable")
        print("Exécuter d'abord:")
        print("  1. cd ../hdfs && python init_structure.py")
        print("  2. cd ../back && python api.py (générer des événements)")
        print("  3. Ou cd ../kafka && python consumer.py (si Kafka actif)")
        spark.stop()
        return
    
    # Exécuter les analyses
    compute_sales_kpis(spark)
    compute_product_stats(spark)
    compute_stock_alerts(spark)
    
    print("\n" + "="*60)
    print("Traitement terminé")
    print(f"Résultats disponibles dans: {os.path.abspath(HDFS_CURATED)}")
    print("="*60)
    
    spark.stop()

if __name__ == '__main__':
    main()
