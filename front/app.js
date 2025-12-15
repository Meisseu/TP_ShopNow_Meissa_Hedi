// Gestion du panier (localStorage)
function getCart() {
    return JSON.parse(localStorage.getItem('cart') || '[]');
}

function saveCart(cart) {
    localStorage.setItem('cart', JSON.stringify(cart));
}

function clearCart() {
    localStorage.removeItem('cart');
    updateCartCount();
}

function addToCart(id, nom, prix, quantite = 1) {
    const cart = getCart();
    const existing = cart.find(item => item.id === id);
    
    if (existing) {
        existing.quantite += quantite;
    } else {
        cart.push({id, nom, prix, quantite});
    }
    
    saveCart(cart);
    updateCartCount();
    
    // Log événement
    logEvent('article_ajoute_au_panier', {
        id_produit: id,
        quantite: quantite,
        prix_unitaire: prix
    });
    
    alert(`${nom} ajouté au panier`);
}

function updateCartCount() {
    const cart = getCart();
    const count = cart.reduce((sum, item) => sum + item.quantite, 0);
    const countElements = document.querySelectorAll('#cart-count');
    countElements.forEach(el => el.textContent = `(${count})`);
}

// Log événements vers le back (ou console si API indisponible)
async function logEvent(type, data) {
    const event = {
        type: type,
        timestamp: new Date().toISOString(),
        id_client: sessionStorage.getItem('client_id') || 'anonymous',
        ...data
    };
    
    console.log('EVENT:', event);
    
    try {
        await fetch('http://localhost:5000/events', {
            method: 'POST',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify(event)
        });
    } catch (error) {
        console.warn('API events indisponible, log local uniquement');
    }
}

// Initialiser le compteur panier au chargement
document.addEventListener('DOMContentLoaded', updateCartCount);
