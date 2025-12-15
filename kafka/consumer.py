"""
Consommateur Kafka - Lit les événements depuis Kafka et les stocke dans HDFS (simulé)
"""
from kafka import KafkaConsumer
import json
import os
from datetime import datetime

# Configuration
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']
TOPICS = ['catalogue', 'panier', 'commandes', 'paiements', 'stocks']
HDFS_BRUT_DIR = '../hdfs/brut'

def create_consumer(topics):
    """Créer un consommateur Kafka"""
    return KafkaConsumer(
        *topics,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        group_id='shopnow-hdfs-ingestion',
        auto_offset_reset='earliest',
        enable_auto_commit=True
    )

def save_to_hdfs(topic, event):
    """Sauvegarder l'événement dans HDFS (simulé en local)"""
    # Structure: /hdfs/brut/{topic}/dt=YYYY-MM-DD/events.json
    date_str = datetime.now().strftime('%Y-%m-%d')
    event_dir = os.path.join(HDFS_BRUT_DIR, topic, f'dt={date_str}')
    os.makedirs(event_dir, exist_ok=True)
    
    filepath = os.path.join(event_dir, 'events.json')
    
    with open(filepath, 'a', encoding='utf-8') as f:
        f.write(json.dumps(event, ensure_ascii=False) + '\n')

def consume_events():
    """Consommer les événements Kafka et les ingérer dans HDFS"""
    consumer = create_consumer(TOPICS)
    
    print(f"Consommateur démarré sur topics: {TOPICS}")
    print(f"Destination HDFS: {HDFS_BRUT_DIR}")
    print("\nEn attente d'événements... (Ctrl+C pour arrêter)\n")
    
    count = 0
    
    try:
        for message in consumer:
            topic = message.topic
            event = message.value
            
            # Sauvegarder dans HDFS
            save_to_hdfs(topic, event)
            
            count += 1
            event_type = event.get('type', 'unknown')
            print(f"[{count}] {topic} <- {event_type} (partition {message.partition}, offset {message.offset})")
            
    except KeyboardInterrupt:
        print(f"\n\nArrêt du consommateur. {count} événements traités.")
    finally:
        consumer.close()

if __name__ == '__main__':
    print("=== Consommateur Kafka -> HDFS ===\n")
    
    try:
        consume_events()
    except Exception as e:
        print(f"\nErreur: {e}")
        print("\nAssurez-vous que:")
        print("- Kafka est démarré (localhost:9092)")
        print("- Les topics existent (ou auto.create.topics.enable=true)")
        print("- kafka-python est installé: pip install kafka-python")
