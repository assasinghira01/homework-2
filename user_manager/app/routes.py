from flask import Blueprint, request, jsonify
from app.database import get_db_connection
from kafka import KafkaProducer
import json

# Definiamo un Blueprint (un gruppo di rotte)
user_bp = Blueprint('user_bp', __name__)

# aggiugniamo un meccanismo per fare in modo di comunicare un utente elimnato 



@user_bp.route('/register', methods=['POST'])
def register_user():
    data = request.json or {}
    email = data.get('email')
    first_name = data.get('first_name', '')
    last_name = data.get('last_name', '')
    
    if not email:
        return jsonify({"error": "Email mancante"}), 400

    conn = get_db_connection()
    if conn:
        try:
            cur = conn.cursor()
            # Politica At-Most-Once
            cur.execute("INSERT INTO users (email, first_name, last_name) VALUES (%s, %s, %s) ON CONFLICT (email) DO NOTHING", (email, first_name, last_name))
            conn.commit()
            cur.close()
            conn.close()
            return jsonify({"message": f"Utente {email} registrato correttamente (o già presente)."}), 201
        except Exception as e:
            return jsonify({"error": str(e)}), 500
    return jsonify({"error": "Errore DB"}), 500

@user_bp.route('/user/<email>', methods=['DELETE'])
def delete_user(email):
    # 1. Cancellazione dal Database locale (User DB)
    conn = get_db_connection()
    if conn:
        try:
            cur = conn.cursor()
            cur.execute("DELETE FROM users WHERE email = %s", (email,))
            deleted_rows = cur.rowcount
            conn.commit()
            cur.close()
            conn.close()

            if deleted_rows == 0:
                return jsonify({"error": f"L'utente {email} non esiste nel database"}), 404
            
        except Exception as e:
            return jsonify({"error": f"Errore DB: {str(e)}"}), 500
    else:
        return jsonify({"error": "Connessione DB fallita"}), 500

    # 2. INVIO EVENTO SU KAFKA (Dentro la funzione per evitare crash all'avvio)
    try:
        # Inizializziamo il producer 
        producer = KafkaProducer(
            bootstrap_servers=['kafka:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            # Diamo un timeout piccolo per non bloccare Flask se Kafka è giù
            max_block_ms=2000 
        )
        
        event = {"action": "DELETE_USER", "email": email}
        producer.send('user-events', event)
        producer.flush() # Forza l'invio prima di chiudere
        producer.close() # Chiudiamo per liberare risorse
        
        return jsonify({"message": f"Utente {email} cancellato e sincronizzato via Kafka"}), 200

    except Exception as e:
        # Se Kafka fallisce, l'utente è comunque cancellato dal DB locale
        # avvisiamo nel log che la sincronizzazione è fallita
        print(f"[KAFKA ERROR] Impossibile notificare la cancellazione: {e}")
        return jsonify({
            "message": f"Utente {email} cancellato localmente, ma errore sincronizzazione Kafka.",
            "warning": str(e)
        }), 200

# Utility per vedere gli utenti (Debug)
@user_bp.route('/users', methods=['GET'])
def list_users():
    conn = get_db_connection()
    if conn:
        cur = conn.cursor()
        cur.execute("SELECT email, first_name, last_name FROM users")
        rows = cur.fetchall()
        cur.close()
        conn.close()
        return jsonify(rows), 200
    return jsonify([]), 500