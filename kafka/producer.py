"""
Producteur Kafka - Lit les événements depuis data/events/ et les envoie vers Kafka
"""
from kafka import KafkaProducer
import json
import os
import time
from datetime import datetime

# Configuration Kafka
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']
EVENTS_DIR = '../data/events'

# Mapping type d'événement -> topic Kafka
EVENT_TOPICS = {
    'produit_consulte': 'catalogue',
    'article_ajoute_au_panier': 'panier',
    'commande_validee': 'commandes',
    'paiement_accepte': 'paiements',
    'stock_mis_a_jour': 'stocks'
}

def create_producer():
    """Créer un producteur Kafka"""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8') if k else None
    )

def get_partition_key(event):
    """Déterminer la clé de partition selon le type d'événement"""
    event_type = event.get('type')
    
    if event_type in ['commande_validee', 'paiement_accepte']:
        return event.get('id_commande')
    elif event_type == 'stock_mis_a_jour':
        return event.get('id_produit')
    elif event_type in ['produit_consulte', 'article_ajoute_au_panier']:
        return event.get('id_produit')
    
    return None

def send_events_to_kafka():
    """Lire les fichiers d'événements et les envoyer vers Kafka"""
    producer = create_producer()
    
    print(f"Lecture des événements depuis {EVENTS_DIR}")
    
    if not os.path.exists(EVENTS_DIR):
        print(f"Dossier {EVENTS_DIR} introuvable")
        return
    
    sent_count = 0
    
    for filename in os.listdir(EVENTS_DIR):
        if not filename.endswith('.json'):
            continue
        
        filepath = os.path.join(EVENTS_DIR, filename)
        print(f"\nTraitement de {filename}...")
        
        with open(filepath, 'r', encoding='utf-8') as f:
            for line in f:
                try:
                    event = json.loads(line.strip())
                    event_type = event.get('type')
                    topic = EVENT_TOPICS.get(event_type, 'autres')
                    key = get_partition_key(event)
                    
                    # Envoyer vers Kafka
                    future = producer.send(topic, value=event, key=key)
                    future.get(timeout=10)  # Attendre confirmation
                    
                    sent_count += 1
                    print(f"  ✓ {event_type} -> topic '{topic}' (key: {key})")
                    
                except Exception as e:
                    print(f"  ✗ Erreur: {e}")
    
    producer.flush()
    producer.close()
    print(f"\n{sent_count} événements envoyés vers Kafka")

if __name__ == '__main__':
    print("=== Producteur Kafka ShopNow+ ===")
    print(f"Topics utilisés: {list(EVENT_TOPICS.values())}")
    print(f"Serveurs Kafka: {KAFKA_BOOTSTRAP_SERVERS}\n")
    
    try:
        send_events_to_kafka()
    except Exception as e:
        print(f"\nErreur connexion Kafka: {e}")
        print("\nPour utiliser ce script:")
        print("1. Installer Kafka: https://kafka.apache.org/downloads")
        print("2. Démarrer Zookeeper: bin/zookeeper-server-start.sh config/zookeeper.properties")
        print("3. Démarrer Kafka: bin/kafka-server-start.sh config/server.properties")
        print("4. Installer kafka-python: pip install kafka-python")
