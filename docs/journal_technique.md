# Journal technique (Rendu 2)

Profil : full pipeline. Objectif : tracer front->back->Kafka->HDFS->Spark et relier au schema.

## Front
Etapes realisees (concept) :
- Pages : catalogue (liste), fiche produit (dispo, prix, CTA panier), panier (lignes, total, stocks), checkout (adresse, paiement), confirmation.
- Affichage stock : badge vert/rouge + quantite restante si faible (<5) sur fiche produit et panier.
- Evenements envoyes au Back : produit_consulte, article_ajoute_au_panier, commande_validee.
Lien schema : blocs A->B, flux REST JSON.

Reponses questions Front :
1) Pages : catalogue, produit, panier, commande (checkout), confirmation. Pourquoi : couvrir tunnel complet.
2) Stock : afficher statut (dispo/faible/indispo) et quantite restante, desactiver bouton si rupture.
3) Evenements remontees : clic produit (produit_consulte), ajout panier, validation commande; potentiellement suivi UX (abandon etapes).

## Back
Etapes (concept) :
- Endpoints REST (base) :
  - GET /produits, GET /produits/{id}
  - POST /panier/{id_panier}/items
  - POST /commandes (valide le panier + verif stock)
  - POST /paiements (capture paiement)
  - POST /stocks/ajustements (retours/inventaire)
- Publication Kafka : apres creation commande, paiement OK, mise a jour stock.
- Cohesion stock (concept) : verrou optimiste/pessimiste par id_produit, verification stock avant debit, commit unique (transaction DB ou saga), publication evenement apres succes.
Lien schema : bloc B et fleches vers topics K1..K5.

Reponses questions Back :
1) Endpoints mini : produits (GET), stocks (GET/ajustement), commandes (POST), paiements (POST), panier (POST/PUT/DELETE items).
2) Envoi vers Kafka : commande creee, paiement accepte, stock decremente/incremente, annulation/retour.
3) Coherence stock : check-and-set sur stock, verrou par produit, compensation en cas d echec paiement, idempotence sur mise a jour.

## Kafka
Etapes (concept) :
- Topics par domaine : catalogue, panier, commandes, paiements, stocks.
- Cle de partition :
  - commandes/paiements : id_commande (garantit ordre par commande).
  - stock : id_produit (ordre par produit).
- Retention : longue (7-30 j) pour relecture incidents; compaction possible pour stock.
Lien schema : noeuds K1..K5.

Reponses questions Kafka :
1) Organisation par domaine (orders, stock, catalogue) pour isolation et ACL.
2) Cle : id_commande pour coherence commande/paiement; id_produit pour stock. Permet ordre et repartition charge.
3) Rejeu/analyses : conserver JSON brut, partitions par temps, offsets commits pour consumers; replay vers HDFS ou topics de correction.

## HDFS
Etapes (concept) :
- Arbo proposee :
  - /ecommerce/brut/{catalogue,panier,commandes,paiements,stocks}/dt=YYYY-MM-DD/
  - /ecommerce/curated/{ventes,stocks,produits}/dt=YYYY-MM-DD/
  - /ecommerce/historique/{ventes,stocks}/annee=YYYY/mois=MM/jour=DD/
- Formats : JSON en brut; Parquet colonne en curated/historique; CSV optionnel pour exports.
- Partitionnement : par date evenement; pour ventes aussi par id_produit pour requetes ciblées.
Lien schema : H1..H8.

Reponses questions HDFS :
1) Arbo ci-dessus (brut/curated/historique) pour separer niveaux de qualite et perimetres.
2) Retrouver commandes d un jour : requete sur partition dt=YYYY-MM-DD. Historique produit : filtre id_produit + partitions date.
3) Formats : JSON a l ingestion (flexible), Parquet en curated (perf, schema), CSV seulement pour partage externe.

## Spark
Etapes (concept) :
- Jobs batch quotidiens (ou micro-batch Structured Streaming) lisent /brut/.* et ecrivent /curated/.
- Indicateurs :
  - CA par jour / canal / categorie.
  - Top produits vus/achetes.
  - Taux de conversion visite -> achat.
  - Taux rupture et delai moyen avant restock.
- Regle metier exemple : produit en risque de rupture si stock_apres < 5 et ventes moyennes 24h > 2 * stock_apres.
- Temps reel vs batch : micro-batch pour alertes stock/paiement; batch journalier pour reporting lourd.
Lien schema : S1,S2,S3 -> H6,H7,H8.

Reponses questions Spark :
1) Indicateurs priorite : CA, top produits, conversion, ruptures.
2) Regle : alerte rupture (seuil dynamique vs ventes), panier abandonne apres X minutes sans paiement.
3) Quasi temps reel pour alertes et monitoring; batch (jour/heure) pour reporting financier stable.

## Captures d ecran
A completer en contexte reel :
- Front : vues catalogue/panier/checkout.
- Back : tests API (curl/Postman) avec payload evenements.
- Kafka : topics et messages (kafka-console-consumer, UI si dispo).
- HDFS : ls sur partitions, apercu fichier.
- Spark : job notebook ou spark-submit avec metrics.
