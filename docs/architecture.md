# Schema et flux (Rendu 1)

Vue globale :
- Front : pages catalogue, fiche produit, panier, checkout. Envoie actions au Back.
- Back : API REST (produits, panier, commande, paiement). Publie evenements vers Kafka.
- Kafka : topics par domaine (catalogue, panier, commandes, paiements, stocks).
- HDFS : zones /ecommerce/brut pour JSON, /ecommerce/curated pour Parquet, /ecommerce/historique pour conservation longue.
- Spark : jobs batch (quotidien) ou micro-batch (quasi temps reel) pour indicateurs et alertes.

```mermaid
graph TD
  A[Front Web/Mobile] -->|REST JSON| B[API Back]
  B -->|events JSON| K1((Kafka topic: catalogue))
  B -->|events JSON| K2((Kafka topic: panier))
  B -->|events JSON| K3((Kafka topic: commandes))
  B -->|events JSON| K4((Kafka topic: paiements))
  B -->|events JSON| K5((Kafka topic: stocks))

  subgraph Ingestion & Stockage
    K1 -->|stream| H1[HDFS /ecommerce/brut/catalogue/]
    K2 -->|stream| H2[HDFS /ecommerce/brut/panier/]
    K3 -->|stream| H3[HDFS /ecommerce/brut/commandes/]
    K4 -->|stream| H4[HDFS /ecommerce/brut/paiements/]
    K5 -->|stream| H5[HDFS /ecommerce/brut/stocks/]
  end

  subgraph Traitements Spark
    S1[Job agg CA/par jour] --> H6[HDFS /ecommerce/curated/ventes/]
    S2[Job ruptures stock] --> H7[HDFS /ecommerce/curated/stocks/]
    S3[Top produits vus/achetes] --> H8[HDFS /ecommerce/curated/produits/]
  end

  H1-->S3
  H2-->S3
  H3-->S1
  H4-->S1
  H5-->S2

  S1-->D[Exports dashboard]
  S2-->D
  S3-->D
```

Formats :
- Echanges Front->Back : JSON REST.
- Back->Kafka : JSON schema stable.
- Kafka->HDFS : JSON brut, rotation par date/heure.
- Spark output : Parquet partitionne par date et domaine, plus CSV pour exports ponctuels.

Flux (texte court) :
1) Client consulte produit / ajoute panier / valide commande depuis le Front.
2) Le Back verifie stock, cree commande, confirme paiement, decremente stock.
3) Chaque action Back publie un evenement vers Kafka (panier, commande, paiement, stock).
4) Connecteurs ingèrent Kafka -> HDFS (zone brut). Schemas sont conserves pour audit/rejeu.
5) Spark lit HDFS brut, produit indicateurs (CA, top produits, ruptures) ecrit en Parquet dans curated/historique.
6) Dashboards ou exports lisent curated pour la direction ou les operations.
