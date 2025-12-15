# HDFS - ShopNow+

Simulation locale de l'arborescence HDFS pour le stockage des données e-commerce.

## Structure proposée

```
/ecommerce/
├── brut/               # Zone bronze - données brutes depuis Kafka
│   ├── catalogue/      # Événements produit_consulte
│   ├── panier/         # Événements article_ajoute_au_panier
│   ├── commandes/      # Événements commande_validee
│   ├── paiements/      # Événements paiement_accepte
│   └── stocks/         # Événements stock_mis_a_jour
│
├── curated/            # Zone silver - données transformées et nettoyées
│   ├── ventes/         # Agrégations CA, conversion, etc.
│   ├── stocks/         # État stocks avec alertes
│   └── produits/       # Top produits, stats consultation/achat
│
└── historique/         # Zone gold - archivage long terme
    ├── ventes/         # Conservation >1 an pour analyses historiques
    └── stocks/         # Historique mouvements stock
```

## Formats

- **Brut (bronze)**: JSON - flexibilité, audit, rejeu
- **Curated (silver/gold)**: Parquet - performance lecture, compression, schéma fort
- **Exports**: CSV - partage externe si besoin

## Partitionnement

- Brut: `dt=YYYY-MM-DD` (par date événement)
- Curated: `dt=YYYY-MM-DD` (par date traitement)
- Historique: `annee=YYYY/mois=MM/jour=DD` (granularité fine pour archivage)

## Initialisation

```bash
python init_structure.py
```

## Usage avec Spark

Les jobs Spark lisent depuis `/brut/` et écrivent dans `/curated/` et `/historique/`.

Exemple pour retrouver:
- Toutes les commandes du 2025-12-15: `/ecommerce/brut/commandes/dt=2025-12-15/`
- Historique ventes produit p001: filtre Spark sur `/ecommerce/curated/ventes/` avec `id_produit='p001'`
