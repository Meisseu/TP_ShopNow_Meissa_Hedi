"""
Script pour créer les topics Kafka avec configuration appropriée
"""
from kafka.admin import KafkaAdminClient, NewTopic

KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']

TOPICS_CONFIG = [
    {'name': 'catalogue', 'partitions': 3, 'replication': 1},
    {'name': 'panier', 'partitions': 3, 'replication': 1},
    {'name': 'commandes', 'partitions': 5, 'replication': 1},
    {'name': 'paiements', 'partitions': 5, 'replication': 1},
    {'name': 'stocks', 'partitions': 3, 'replication': 1},
]

def create_topics():
    """Créer les topics Kafka"""
    admin_client = KafkaAdminClient(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        client_id='shopnow-admin'
    )
    
    # Récupérer topics existants
    existing_topics = admin_client.list_topics()
    
    # Créer nouveaux topics
    new_topics = []
    for config in TOPICS_CONFIG:
        if config['name'] not in existing_topics:
            topic = NewTopic(
                name=config['name'],
                num_partitions=config['partitions'],
                replication_factor=config['replication']
            )
            new_topics.append(topic)
            print(f"Création topic '{config['name']}' ({config['partitions']} partitions)")
        else:
            print(f"Topic '{config['name']}' existe déjà")
    
    if new_topics:
        admin_client.create_topics(new_topics=new_topics, validate_only=False)
        print(f"\n{len(new_topics)} topic(s) créé(s)")
    else:
        print("\nAucun topic à créer")
    
    admin_client.close()

if __name__ == '__main__':
    print("=== Création des topics Kafka ===\n")
    
    try:
        create_topics()
    except Exception as e:
        print(f"\nErreur: {e}")
        print("\nAssurez-vous que Kafka est démarré sur localhost:9092")
