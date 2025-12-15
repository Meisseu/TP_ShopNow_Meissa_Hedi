# API Backend ShopNow+

API REST Flask pour gérer produits, commandes, paiements et stocks.

## Installation

```bash
pip install -r requirements.txt
```

## Lancement

```bash
python api.py
```

L'API écoute sur http://localhost:5000

## Endpoints

- `GET /produits` - Liste des produits
- `GET /produits/<id>` - Détail d'un produit
- `POST /commandes` - Créer une commande (décrémente stock, log événements)
- `POST /events` - Logger un événement (produit_consulte, article_ajoute_au_panier...)
- `POST /stocks/<id>` - Ajuster le stock d'un produit

## Événements émis

Chaque action Back publie un événement JSON dans `../data/events/`:
- produit_consulte
- article_ajoute_au_panier
- commande_validee
- paiement_accepte
- stock_mis_a_jour

Ces fichiers simulent l'ingestion Kafka -> HDFS.
