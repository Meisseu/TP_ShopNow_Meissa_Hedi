"""
Script pour initialiser l'arborescence HDFS simulée en local
"""
import os
from pathlib import Path

# Structure HDFS proposée
HDFS_STRUCTURE = {
    'brut': [
        'catalogue',
        'panier', 
        'commandes',
        'paiements',
        'stocks'
    ],
    'curated': [
        'ventes',
        'stocks',
        'produits'
    ],
    'historique': [
        'ventes',
        'stocks'
    ]
}

BASE_DIR = 'ecommerce'

def create_hdfs_structure():
    """Créer l'arborescence HDFS locale"""
    print("Création de l'arborescence HDFS simulée...\n")
    
    for zone, subdirs in HDFS_STRUCTURE.items():
        for subdir in subdirs:
            path = os.path.join(BASE_DIR, zone, subdir)
            os.makedirs(path, exist_ok=True)
            print(f"✓ /{path}/")
            
            # Créer un README dans chaque dossier
            readme_path = os.path.join(path, 'README.txt')
            with open(readme_path, 'w', encoding='utf-8') as f:
                f.write(f"Zone: {zone}\n")
                f.write(f"Domaine: {subdir}\n\n")
                
                if zone == 'brut':
                    f.write("Format: JSON (événements bruts depuis Kafka)\n")
                    f.write("Partitionnement: dt=YYYY-MM-DD\n")
                    f.write("Source: Kafka consumer\n")
                elif zone == 'curated':
                    f.write("Format: Parquet (données transformées)\n")
                    f.write("Partitionnement: dt=YYYY-MM-DD\n")
                    f.write("Source: Jobs Spark\n")
                elif zone == 'historique':
                    f.write("Format: Parquet (archivage long terme)\n")
                    f.write("Partitionnement: annee=YYYY/mois=MM/jour=DD\n")
                    f.write("Source: Jobs Spark (rétention > 1 an)\n")
    
    print(f"\nArborescence créée dans: {os.path.abspath(BASE_DIR)}")

if __name__ == '__main__':
    print("=== Initialisation HDFS ShopNow+ ===\n")
    create_hdfs_structure()
