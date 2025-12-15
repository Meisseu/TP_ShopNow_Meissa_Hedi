from flask import Flask, request, jsonify
from flask_cors import CORS
from datetime import datetime
import json
import os

app = Flask(__name__)
CORS(app)  # Permet les requêtes cross-origin depuis le front

# Base de données mock
PRODUCTS = [
    {'id': 'p001', 'nom': 'Laptop Dell XPS', 'prix': 1299.99, 'stock': 15, 'categorie': 'Informatique', 'description': 'Ordinateur portable haute performance'},
    {'id': 'p002', 'nom': 'iPhone 15 Pro', 'prix': 1199.99, 'stock': 3, 'categorie': 'Téléphonie', 'description': 'Smartphone dernière génération'},
    {'id': 'p003', 'nom': 'Casque Sony WH-1000XM5', 'prix': 349.99, 'stock': 25, 'categorie': 'Audio', 'description': 'Casque à réduction de bruit active'},
    {'id': 'p004', 'nom': 'Tablette iPad Air', 'prix': 699.99, 'stock': 0, 'categorie': 'Informatique', 'description': 'Tablette Apple performante'},
    {'id': 'p005', 'nom': 'Montre Apple Watch', 'prix': 449.99, 'stock': 8, 'categorie': 'Accessoires', 'description': 'Montre connectée Apple'},
]

# Dossier pour stocker les événements
EVENTS_DIR = '../data/events'
os.makedirs(EVENTS_DIR, exist_ok=True)

def log_event_to_file(event):
    """Enregistre l'événement dans un fichier JSON (simulation Kafka -> HDFS)"""
    date_str = datetime.now().strftime('%Y-%m-%d')
    event_type = event.get('type', 'unknown')
    file_path = os.path.join(EVENTS_DIR, f'{event_type}_{date_str}.json')
    
    with open(file_path, 'a', encoding='utf-8') as f:
        f.write(json.dumps(event, ensure_ascii=False) + '\n')

@app.route('/produits', methods=['GET'])
def get_products():
    """Liste tous les produits"""
    return jsonify(PRODUCTS)

@app.route('/produits/<product_id>', methods=['GET'])
def get_product(product_id):
    """Détail d'un produit"""
    product = next((p for p in PRODUCTS if p['id'] == product_id), None)
    if product:
        return jsonify(product)
    return jsonify({'error': 'Produit non trouvé'}), 404

@app.route('/commandes', methods=['POST'])
def create_order():
    """Créer une commande"""
    data = request.json
    
    # Vérification et décrémentation du stock
    for item in data.get('items', []):
        product = next((p for p in PRODUCTS if p['id'] == item['id_produit']), None)
        if not product:
            return jsonify({'error': f'Produit {item["id_produit"]} introuvable'}), 400
        if product['stock'] < item['quantite']:
            return jsonify({'error': f'Stock insuffisant pour {product["nom"]}'}), 400
    
    # Décrémente le stock
    for item in data['items']:
        product = next(p for p in PRODUCTS if p['id'] == item['id_produit'])
        product['stock'] -= item['quantite']
        
        # Log événement stock_mis_a_jour
        stock_event = {
            'type': 'stock_mis_a_jour',
            'id_produit': product['id'],
            'variation': -item['quantite'],
            'stock_apres': product['stock'],
            'motif': 'commande',
            'id_commande': data['id_commande'],
            'timestamp': datetime.now().isoformat()
        }
        log_event_to_file(stock_event)
        print(f'EVENT stock_mis_a_jour: {stock_event}')
    
    # Log événement commande_validee
    order_event = {
        'type': 'commande_validee',
        **data
    }
    log_event_to_file(order_event)
    print(f'EVENT commande_validee: {order_event}')
    
    # Simuler paiement accepté
    payment_event = {
        'type': 'paiement_accepte',
        'id_paiement': f'pay_{datetime.now().timestamp()}',
        'id_commande': data['id_commande'],
        'montant': data['total_ttc'],
        'devise': data['devise'],
        'moyen_paiement': data['moyen_paiement'],
        'statut_paiement': 'accepte',
        'timestamp': datetime.now().isoformat()
    }
    log_event_to_file(payment_event)
    print(f'EVENT paiement_accepte: {payment_event}')
    
    return jsonify({'success': True, 'id_commande': data['id_commande']}), 201

@app.route('/events', methods=['POST'])
def log_event():
    """Endpoint pour logger les événements front (consultation, ajout panier...)"""
    event = request.json
    log_event_to_file(event)
    print(f'EVENT {event.get("type")}: {event}')
    return jsonify({'success': True}), 201

@app.route('/stocks/<product_id>', methods=['POST'])
def update_stock(product_id):
    """Ajustement manuel du stock (retours, inventaire...)"""
    product = next((p for p in PRODUCTS if p['id'] == product_id), None)
    if not product:
        return jsonify({'error': 'Produit non trouvé'}), 404
    
    data = request.json
    variation = data.get('variation', 0)
    motif = data.get('motif', 'ajustement')
    
    stock_avant = product['stock']
    product['stock'] += variation
    
    stock_event = {
        'type': 'stock_mis_a_jour',
        'id_produit': product_id,
        'variation': variation,
        'stock_avant': stock_avant,
        'stock_apres': product['stock'],
        'motif': motif,
        'timestamp': datetime.now().isoformat()
    }
    log_event_to_file(stock_event)
    print(f'EVENT stock_mis_a_jour: {stock_event}')
    
    return jsonify({'success': True, 'stock': product['stock']})

if __name__ == '__main__':
    print('API ShopNow+ démarrée sur http://localhost:5000')
    print(f'Événements stockés dans: {os.path.abspath(EVENTS_DIR)}')
    app.run(debug=True, port=5000)
