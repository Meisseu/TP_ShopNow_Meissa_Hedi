# Kafka - ShopNow+

Scripts pour gérer les topics, producteurs et consommateurs Kafka.

## Prérequis

1. Kafka installé et démarré:
```bash
# Démarrer Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# Démarrer Kafka
bin/kafka-server-start.sh config/server.properties
```

2. Installer kafka-python:
```bash
pip install kafka-python
```

## Scripts

### create_topics.py
Créer les topics Kafka avec configuration:
- catalogue (3 partitions)
- panier (3 partitions)
- commandes (5 partitions)
- paiements (5 partitions)
- stocks (3 partitions)

```bash
python create_topics.py
```

### producer.py
Lit les événements depuis `../data/events/` et les envoie vers Kafka.
Utilise des clés de partition selon le type (id_commande, id_produit).

```bash
python producer.py
```

### consumer.py
Consomme les événements Kafka et les stocke dans `../hdfs/brut/{topic}/dt=YYYY-MM-DD/`.
Simule l'ingestion Kafka -> HDFS.

```bash
python consumer.py
```

## Organisation des topics

- **catalogue** / **panier**: événements consultation/ajout (clé: id_produit)
- **commandes** / **paiements**: flux transactionnel (clé: id_commande pour ordre garanti)
- **stocks**: mises à jour stock (clé: id_produit pour cohérence par produit)

Retention: 7-30 jours pour relecture incidents. Compaction possible sur stocks.
