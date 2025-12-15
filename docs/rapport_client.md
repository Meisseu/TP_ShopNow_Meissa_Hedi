# Rapport de synthese client (Rendu 3)

Destinataire : direction ShopNow+. Ton non technique.

Histoire du flux :
1) Le client consulte le catalogue, voit le stock, ajoute au panier, valide sa commande.
2) Le site (Front) appelle l API (Back) qui verifie les stocks, enregistre la commande, traite le paiement.
3) Chaque etape produit un evenement (commande, paiement, stock). Ces evenements transitent par Kafka pour etre traces et relies aux autres briques.
4) Les evenements sont stockes dans HDFS : d abord en brut (copie exacte), puis consolides en formats optimises.
5) Les jobs Spark analysent ces donnees pour fournir indicateurs et alertes.

Role de chaque brique :
- Front : experience client, collecte des interactions.
- Back : logique metier, cohérence commande/paiement/stock, emission des evenements.
- Kafka : colonne vertébrale temps reel, assure que chaque evenement est transmis et rejouable.
- HDFS : memoire long terme, trace toutes les operations pour audit et analyses.
- Spark : moteur analytique qui transforme les evenements en indicateurs utiles.

Ce que la plateforme permet :
- Suivre les ventes (CA, paniers, paiements) presque en temps reel.
- Detecter rapidement les ruptures de stock et declencher des actions.
- Identifier les produits les plus vus et les plus achetes pour ajuster le catalogue.

Role et position (profil full pipeline) :
- Conception du schema global et de la circulation des evenements.
- Definition des topics Kafka et des tables HDFS.
- Conception des indicateurs Spark pour le pilotage.

Pistes d evolution :
- Dashboard temps reel (CA minute, alertes stocks faibles, paiements en erreur) connecte sur les sorties Spark streaming.
- Alertes proactives (mail/Slack) quand un produit passe sous un seuil de stock ou quand un taux d echec paiement depasse un seuil.
- Recommandations personnalisees basees sur historique produit_consulte et achat (modele simple top-N ou ML plus tard).
