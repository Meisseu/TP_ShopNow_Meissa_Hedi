# Schéma d'architecture ShopNow+

## Vue globale du flux de données

```mermaid
graph TB
    subgraph "Couche Client"
        User[👤 Client Web/Mobile]
    end
    
    subgraph "Couche Présentation"
        FrontCatalogue[📱 Page Catalogue<br/>Liste produits + stocks]
        FrontProduit[📄 Page Produit<br/>Détails + ajout panier]
        FrontPanier[🛒 Page Panier<br/>Validation commande]
    end
    
    subgraph "Couche Application"
        API[⚙️ API Back Flask<br/>Endpoints REST]
        APIEndpoints["GET /produits<br/>POST /commandes<br/>POST /events<br/>POST /stocks"]
    end
    
    subgraph "Couche Messaging"
        K1[📨 Topic: catalogue<br/>3 partitions]
        K2[📨 Topic: panier<br/>3 partitions]
        K3[📨 Topic: commandes<br/>5 partitions]
        K4[📨 Topic: paiements<br/>5 partitions]
        K5[📨 Topic: stocks<br/>3 partitions]
    end
    
    subgraph "Couche Stockage - Zone Bronze"
        H1[💾 HDFS /brut/catalogue/<br/>Format: JSON]
        H2[💾 HDFS /brut/panier/<br/>Format: JSON]
        H3[💾 HDFS /brut/commandes/<br/>Format: JSON]
        H4[💾 HDFS /brut/paiements/<br/>Format: JSON]
        H5[💾 HDFS /brut/stocks/<br/>Format: JSON]
    end
    
    subgraph "Couche Analytics"
        S1[⚡ Spark Job: CA quotidien<br/>Agrégation ventes]
        S2[⚡ Spark Job: Alertes stock<br/>Détection ruptures]
        S3[⚡ Spark Job: Top produits<br/>Classement ventes]
    end
    
    subgraph "Couche Stockage - Zone Silver/Gold"
        C1[📊 HDFS /curated/ventes/<br/>Format: Parquet<br/>Partition: date]
        C2[📊 HDFS /curated/stocks/<br/>Format: Parquet<br/>Partition: date]
        C3[📊 HDFS /curated/produits/<br/>Format: Parquet<br/>Top produits]
    end
    
    subgraph "Couche Visualisation"
        Dashboard[📈 Dashboard BI<br/>CA, KPIs, Alertes]
    end
    
    User -->|Navigation| FrontCatalogue
    User -->|Clic produit| FrontProduit
    User -->|Ajout panier| FrontPanier
    
    FrontCatalogue -->|REST GET| API
    FrontProduit -->|REST GET/POST| API
    FrontPanier -->|REST POST| API
    
    API --> APIEndpoints
    
    APIEndpoints -->|Event JSON| K1
    APIEndpoints -->|Event JSON| K2
    APIEndpoints -->|Event JSON| K3
    APIEndpoints -->|Event JSON| K4
    APIEndpoints -->|Event JSON| K5
    
    K1 -->|Stream| H1
    K2 -->|Stream| H2
    K3 -->|Stream| H3
    K4 -->|Stream| H4
    K5 -->|Stream| H5
    
    H1 -->|Read JSON| S3
    H2 -->|Read JSON| S3
    H3 -->|Read JSON| S1
    H4 -->|Read JSON| S1
    H5 -->|Read JSON| S2
    
    S1 -->|Write Parquet| C1
    S2 -->|Write Parquet| C2
    S3 -->|Write Parquet| C3
    
    C1 --> Dashboard
    C2 --> Dashboard
    C3 --> Dashboard

    style User fill:#e1f5ff
    style FrontCatalogue fill:#fff4e1
    style FrontProduit fill:#fff4e1
    style FrontPanier fill:#fff4e1
    style API fill:#e8f5e9
    style K1 fill:#f3e5f5
    style K2 fill:#f3e5f5
    style K3 fill:#f3e5f5
    style K4 fill:#f3e5f5
    style K5 fill:#f3e5f5
    style H1 fill:#e3f2fd
    style H2 fill:#e3f2fd
    style H3 fill:#e3f2fd
    style H4 fill:#e3f2fd
    style H5 fill:#e3f2fd
    style S1 fill:#fff3e0
    style S2 fill:#fff3e0
    style S3 fill:#fff3e0
    style C1 fill:#e8f5e9
    style C2 fill:#e8f5e9
    style C3 fill:#e8f5e9
    style Dashboard fill:#fce4ec
```

## Flux détaillé par événement

### 1️⃣ Consultation produit
```
Client → Front → GET /produits/{id} → API
                                      ↓
                           Event: produit_consulte
                                      ↓
                              Topic: catalogue
                                      ↓
                        HDFS /brut/catalogue/dt=YYYY-MM-DD
                                      ↓
                           Spark Job: Top produits
                                      ↓
                      HDFS /curated/produits/ (Parquet)
```

### 2️⃣ Ajout au panier
```
Client → Panier → POST /events → API
                                   ↓
                    Event: article_ajoute_au_panier
                                   ↓
                           Topic: panier
                                   ↓
                     HDFS /brut/panier/dt=YYYY-MM-DD
```

### 3️⃣ Validation commande
```
Client → Checkout → POST /commandes → API
                                       ↓
                           Events multiples:
                           - commande_validee
                           - paiement_accepte
                           - stock_mis_a_jour (par produit)
                                       ↓
                    Topics: commandes, paiements, stocks
                                       ↓
                         HDFS /brut/* (JSON)
                                       ↓
                    Spark Jobs: CA + Alertes stock
                                       ↓
              HDFS /curated/{ventes,stocks}/ (Parquet)
                                       ↓
                          Dashboard temps réel
```

## Formats de données

| Couche | Format | Raison |
|--------|--------|--------|
| Front → Back | JSON REST | Standard web, lisible |
| Back → Kafka | JSON compact | Flexibilité schéma, interopérabilité |
| Kafka → HDFS brut | JSON newline | Audit, rejeu, debug |
| Spark → HDFS curated | Parquet | Performance, compression, typage fort |
| HDFS → Dashboard | Parquet/CSV | Efficacité lecture / export externe |

## Partitionnement

- **Kafka topics**: Clé = `id_commande` (commandes/paiements) ou `id_produit` (stocks/catalogue)
- **HDFS brut**: `dt=YYYY-MM-DD` (partition par date événement)
- **HDFS curated**: `dt=YYYY-MM-DD` (partition par date traitement)
- **HDFS historique**: `annee=YYYY/mois=MM/jour=DD` (granularité fine)

## Rétention des données

- **Kafka**: 7-30 jours (relecture incidents)
- **HDFS brut**: 90 jours (audit)
- **HDFS curated**: 2 ans (reporting)
- **HDFS historique**: Illimité (légal, analyses long terme)

## Pour visualiser ce schéma

1. Copier le contenu mermaid
2. Coller sur https://mermaid.live
3. Ou installer extension Mermaid dans VS Code
4. Ou exporter en PNG/SVG
