# Guide d'exécution - TP ShopNow+

Guide complet pour tester la plateforme e-commerce avec le flux Front → Back → Kafka → HDFS → Spark.

## Option 1: Mode simplifié (sans Kafka)

Le plus rapide pour générer des données et tester les jobs Spark.

### Étape 1: Initialiser HDFS

```bash
cd hdfs
python init_structure.py
cd ..
```

### Étape 2: Démarrer l'API Back

```bash
cd back
pip install -r requirements.txt
python api.py
```

L'API écoute sur http://localhost:5000 et génère des événements dans `data/events/`.

### Étape 3: Utiliser le Front

Ouvrir dans un navigateur: `front/index.html`

Actions possibles:
- Consulter le catalogue
- Voir détails d'un produit
- Ajouter au panier
- Valider une commande

Les événements sont automatiquement loggés dans `data/events/` et `hdfs/ecommerce/brut/`.

### Étape 4: Analyser avec Spark

```bash
cd spark
pip install -r requirements.txt
python batch_analytics.py
```

Le job calcule:
- CA par jour, panier moyen
- Top produits consultés/achetés
- Alertes stock

Résultats dans `hdfs/ecommerce/curated/` (Parquet).

---

## Option 2: Mode complet (avec Kafka)

Pour un flux réaliste Front → Back → Kafka → HDFS → Spark.

### Prérequis

1. **Kafka installé**: https://kafka.apache.org/downloads
2. **Java 8+** pour Kafka

### Étape 1: Démarrer Kafka

```bash
# Terminal 1 - Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# Terminal 2 - Kafka
bin/kafka-server-start.sh config/server.properties
```

### Étape 2: Créer les topics

```bash
cd kafka
pip install -r requirements.txt
python create_topics.py
cd ..
```

### Étape 3: Démarrer consommateur Kafka → HDFS

```bash
cd kafka
python consumer.py
# Laisse tourner en arrière-plan
```

### Étape 4: Démarrer Back + Front

```bash
cd back
python api.py
# Dans un autre terminal, ouvrir front/index.html
```

### Étape 5: Générer des événements

Utiliser le front pour créer des commandes, ou envoyer manuellement:

```bash
cd kafka
python producer.py
```

### Étape 6: Analyser avec Spark

```bash
cd spark
python batch_analytics.py

# Pour streaming temps réel:
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 streaming_analytics.py
```

---

## Structure des fichiers générés

```
TP_groupe_ecommerce/
├── data/events/                    # Événements bruts depuis API
│   ├── produit_consulte_2025-12-15.json
│   ├── commande_validee_2025-12-15.json
│   └── ...
│
├── hdfs/ecommerce/
│   ├── brut/                       # JSON depuis Kafka/API
│   │   ├── commandes/dt=2025-12-15/
│   │   ├── stocks/dt=2025-12-15/
│   │   └── ...
│   │
│   └── curated/                    # Parquet depuis Spark
│       ├── ventes/dt=2025-12-15/
│       ├── produits/
│       └── stocks/
│
└── spark-warehouse/                # Tables Spark (si besoin)
```

---

## Captures d'écran à réaliser

Pour le journal technique, prendre des captures:

1. **Front**: catalogue, produit, panier avec stocks
2. **Back API**: terminal montrant les événements loggés
3. **Kafka** (si mode complet): `kafka-console-consumer --topic commandes --bootstrap-server localhost:9092`
4. **HDFS**: `ls -R hdfs/ecommerce/brut/`
5. **Spark**: sortie console du job batch avec KPIs

---

## Dépannage

**Erreur connexion Kafka**: Vérifier que Kafka écoute sur localhost:9092
```bash
nc -zv localhost 9092
```

**Aucun événement dans HDFS**: Vérifier que le consommateur Kafka tourne et que l'API génère bien des events.

**Spark ne trouve pas les données**: Lancer `hdfs/init_structure.py` puis générer des commandes via le front.

**API CORS**: Si le front ne peut pas appeler l'API, vérifier que flask-cors est installé.

---

## Commandes utiles

```bash
# Lister événements générés
ls -lh data/events/

# Compter lignes par fichier
wc -l data/events/*.json

# Voir contenu HDFS brut
cat hdfs/ecommerce/brut/commandes/dt=*/events.json | head

# Lire Parquet curated (si pyspark installé)
python -c "from pyspark.sql import SparkSession; spark = SparkSession.builder.getOrCreate(); spark.read.parquet('hdfs/ecommerce/curated/ventes').show()"
```
