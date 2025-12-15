# Spark Analytics - ShopNow+

Jobs Spark pour analyser les données e-commerce et produire des indicateurs.

## Prérequis

```bash
pip install pyspark
```

## Jobs disponibles

### batch_analytics.py

Job batch quotidien lisant HDFS brut et produisant indicateurs dans HDFS curated.

**Indicateurs calculés:**
- CA par jour, nombre de commandes, panier moyen
- Top 10 produits consultés
- Top 10 produits achetés (quantité et CA)
- Alertes stock (produits < 5 unités)

**Usage:**
```bash
python batch_analytics.py
```

**Inputs:** `../hdfs/ecommerce/brut/{commandes,catalogue,stocks}/`  
**Outputs:** `../hdfs/ecommerce/curated/{ventes,produits,stocks}/` (Parquet partitionné)

### streaming_analytics.py

Job streaming temps réel (Structured Streaming) lisant depuis Kafka.

**Agrégations:**
- CA par fenêtre de 1 minute
- Nombre de commandes
- Panier moyen

**Usage:**
```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 streaming_analytics.py
```

**Inputs:** Kafka topics (commandes, paiements, stocks)  
**Outputs:** Console (ou HDFS streaming pour dashboard temps réel)

## Règles métier

**Exemple 1 - Alerte rupture stock:**
```
Si stock_apres < 5 ET ventes_moyennes_24h > 2 * stock_apres
  → Alerte "Risque rupture sous 24h"
```

**Exemple 2 - Conversion:**
```
Taux conversion = nb_commandes / nb_produits_consultés (par produit)
```

## Temps réel vs Batch

- **Temps réel (streaming)**: alertes stock, monitoring CA minute, détection fraude paiement
- **Batch (quotidien/horaire)**: reporting financier, top produits, analyses historiques

Pour ShopNow+: **micro-batch (5-15 min)** pour équilibre réactivité/coût.
