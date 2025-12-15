# Evenements metier e-commerce

Evenements retenus (3 a 5 clefs) :
- produit_consulte
- article_ajoute_au_panier
- commande_validee
- paiement_accepte
- stock_mis_a_jour

Pour chaque evenement :

## produit_consulte
Champs importants :
- id_client (nullable si visiteur)
- id_produit
- timestamp
- canal (web, mobile)
- referer (optionnel)
Utilite : suivi trafic, conversion, recommandations.

Exemple JSON :
```json
{
  "type": "produit_consulte",
  "id_client": "c123" ,
  "id_produit": "p456",
  "timestamp": "2025-12-15T10:02:33Z",
  "canal": "web",
  "referer": "homepage"
}
```

## article_ajoute_au_panier
Champs : id_client, id_panier, id_produit, quantite, prix_unitaire, timestamp.
Utilite : prevision de ventes, relances panier, monitoring UX.

## commande_validee
Champs : id_commande, id_client, items[{id_produit, quantite, prix}], total_ht, total_ttc, devise, timestamp, moyen_paiement, statut_commande.
Utilite : flux transactionnel, calcul CA, pipeline stock.

## paiement_accepte
Champs : id_paiement, id_commande, montant, devise, timestamp, moyen_paiement, statut_paiement, risk_score (optionnel).
Utilite : confirmation vente, declenchement preparation, analyse fraude.

## stock_mis_a_jour
Champs : id_produit, variation (positive/negative), stock_avant, stock_apres, motif (commande, retour, inventaire), timestamp.
Utilite : coherence stocks, alertes ruptures, synchronisation catalogue.

Topic / format :
- Format transport : JSON compact sur Kafka.
- Stockage brut : JSON (zone bronze/brut HDFS).
- Stockage analytique : Parquet partitionne par date (zone silver/gold) pour Spark.
