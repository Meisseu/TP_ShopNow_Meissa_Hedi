# TP Groupe E-commerce - Structure complète

## Vue d'ensemble

Plateforme e-commerce ShopNow+ avec pipeline complet:
**Front** → **Back** → **Kafka** → **HDFS** → **Spark** → **Indicateurs**

## Contenu du dossier

### 📄 Documentation (Rendus TP)

- [docs/events.md](docs/events.md) - Définition des 5 événements métier
- [docs/architecture.md](docs/architecture.md) - Schéma global et flux de données ✅ **Rendu 1**
- [docs/journal_technique.md](docs/journal_technique.md) - Actions par brique + réponses FAQ ✅ **Rendu 2**
- [docs/rapport_client.md](docs/rapport_client.md) - Synthèse non technique ✅ **Rendu 3**

### 💻 Code fonctionnel

#### Front (HTML/JS/CSS)
- [front/index.html](front/index.html) - Catalogue produits
- [front/produit.html](front/produit.html) - Fiche produit détaillée
- [front/panier.html](front/panier.html) - Panier et validation commande
- [front/app.js](front/app.js) - Logique JS (localStorage, événements)
- [front/style.css](front/style.css) - Styles

#### Back (Flask API)
- [back/api.py](back/api.py) - Endpoints REST + émission événements
- [back/requirements.txt](back/requirements.txt) - Dépendances Python

#### Kafka (Producteur/Consommateur)
- [kafka/create_topics.py](kafka/create_topics.py) - Création des 5 topics
- [kafka/producer.py](kafka/producer.py) - Envoi événements vers Kafka
- [kafka/consumer.py](kafka/consumer.py) - Ingestion Kafka → HDFS
- [kafka/requirements.txt](kafka/requirements.txt)

#### HDFS (Arborescence simulée)
- [hdfs/init_structure.py](hdfs/init_structure.py) - Créer brut/curated/historique
- [hdfs/README.md](hdfs/README.md) - Structure et formats

#### Spark (Analytics)
- [spark/batch_analytics.py](spark/batch_analytics.py) - Job batch KPIs
- [spark/streaming_analytics.py](spark/streaming_analytics.py) - Streaming temps réel
- [spark/requirements.txt](spark/requirements.txt)

### 📖 Guides

- [GUIDE_EXECUTION.md](GUIDE_EXECUTION.md) - Instructions complètes mode simplifié/complet
- [demo.ps1](demo.ps1) - Script démo automatisée (Windows PowerShell)

## Démarrage rapide

### Option 1: Démo automatique (5 min)

```powershell
.\demo.ps1
```

Génère événements de test, initialise HDFS, exécute Spark, affiche résultats.

### Option 2: Mode interactif

```bash
# 1. Initialiser HDFS
cd hdfs && python init_structure.py && cd ..

# 2. Démarrer API
cd back && pip install -r requirements.txt && python api.py

# 3. Ouvrir front/index.html dans un navigateur

# 4. Analyser avec Spark
cd spark && pip install pyspark && python batch_analytics.py
```

Voir [GUIDE_EXECUTION.md](GUIDE_EXECUTION.md) pour le mode complet avec Kafka.

## Architecture

```
Client Web → Front (HTML/JS)
                ↓ REST JSON
              Back (Flask API)
                ↓ Events JSON
              Kafka Topics (5)
                ↓ Stream
         HDFS /brut/ (JSON)
                ↓ Spark jobs
       HDFS /curated/ (Parquet)
                ↓
            Dashboard
```

## Événements

1. **produit_consulte** → topic `catalogue`
2. **article_ajoute_au_panier** → topic `panier`
3. **commande_validee** → topic `commandes`
4. **paiement_accepte** → topic `paiements`
5. **stock_mis_a_jour** → topic `stocks`

## Indicateurs Spark

- CA par jour, panier moyen
- Top 10 produits consultés/achetés
- Alertes stock (< 5 unités)
- Taux de conversion (consultation → achat)

## Profil réalisé

**Full pipeline** - Couverture complète Front + Back + Kafka + HDFS + Spark avec documentation et code exécutable.

## Contact

Projet TP IPSSI - Hadoop/Spark - Décembre 2025
