import threading
import sys
import json  
import time
from datetime import datetime, timedelta
from flask import Flask, request, jsonify
from kafka import KafkaConsumer

# Importiamo le funzioni dai  moduli
from app.database import init_db, get_db_connection, update_user_interests
from app.grpc_client import check_user_exists_grpc
from app.scheduler import fetch_opensky_data


print("Inizializzazione Database...", file=sys.stdout)
init_db() 
app = Flask(__name__)



def listen_user_events():
    print("[KAFKA] Inizializzazione Consumer...", flush=True)
    consumer = None
    
    # Riprova finché Kafka non risponde
    while consumer is None:
        try:
            consumer = KafkaConsumer(
                'user-events', 
                bootstrap_servers=['kafka:9092'],
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                # Evita che il consumer si blocchi per sempre se il broker è lento
                request_timeout_ms=5000 
            )
            print("[KAFKA] Connesso e in ascolto!", flush=True)
        except Exception as e:
            print(f"[KAFKA] Broker non pronto ({e}). Riprovo tra 5s...", flush=True)
            time.sleep(5)

    for msg in consumer:
        try:
            event = msg.value
            if event.get('action') == 'DELETE_USER':
                email = event.get('email')
                print(f"[CLEANUP] Rimozione interessi per {email}...", flush=True)
                
                conn = get_db_connection()
                if conn:
                    cur = conn.cursor()
                    cur.execute("DELETE FROM interests WHERE user_email = %s", (email,))
                    conn.commit()
                    cur.close()
                    conn.close()
                    print(f"[CLEANUP] OK: {email} rimosso.")
        except Exception as e:
            print(f"[ERROR KAFKA LOOP] {e}")

# -------------------------------------------------
# VARIABILE GLOBALE: garantisce UN SOLO WORKER
# -------------------------------------------------
worker_thread = None


def start_automatic_worker():
    """
    Avvia il worker SOLO se non è già attivo.
    Garantisce che non ci siano due scheduler paralleli.
    """
    global worker_thread

    if worker_thread and worker_thread.is_alive():
        return

    print("[SYSTEM] Avvio Worker Automatico", file=sys.stdout)
    sys.stdout.flush()

    worker_thread = threading.Thread(target=fetch_opensky_data)
    worker_thread.daemon = True
    worker_thread.start()

# Avviamo il worker all'avvio dell'app
start_automatic_worker()


# -------------------------------------------------
# 1) ATTIVAZIONE MONITORAGGIO 
# -------------------------------------------------
@app.route('/monitor', methods=['POST'])
def add_interests():
    start_automatic_worker() 

    data = request.json or {}
    email = data.get('email')
    
    # Ora accettiamo una LISTA 
    airports = data.get('airports') 
    
    # Parametri opzionali (si applicheranno a TUTTI gli aeroporti della lista)
    high_val = data.get('high_value')
    low_val = data.get('low_value')

    if not email or not airports:
        return jsonify({"error": "Dati mancanti (email, airports)"}), 400
    
    #  se arriva una stringa singola, la mettiamo in lista
    if isinstance(airports, str):
        airports = [airports]

    # Validazione Soglie
    if high_val is not None and low_val is not None:
        try:
            if int(high_val) <= int(low_val):
                return jsonify({"error": "High-value deve essere maggiore di Low-value"}), 400
        except ValueError:
             return jsonify({"error": "I valori devono essere numerici"}), 400

    # Verifica gRPC
    if not check_user_exists_grpc(email):
        return jsonify({"error": "Utente non registrato!"}), 404

    conn = get_db_connection()
    if not conn:
        return jsonify({"error": "Errore connessione DB"}), 500

    try:
        cur = conn.cursor()
        
        # Ciclo sugli aeroporti per fare l'UPSERT (Inserisci o Aggiorna soglie)
        for airport_code in airports:
            airport_code = airport_code.upper().strip()
            
            cur.execute("""
                INSERT INTO interests (user_email, airport_code, high_value, low_value)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (user_email, airport_code) 
                DO UPDATE SET 
                    high_value = EXCLUDED.high_value,
                    low_value = EXCLUDED.low_value
            """, (email, airport_code, high_val, low_val))
        
        conn.commit()
        cur.close()
        conn.close()
        
        return jsonify({
            "message": f"Monitoraggio configurato per {len(airports)} aeroporti.",
            "airports": airports
        }), 201

    except Exception as e:
        return jsonify({"error": str(e)}), 500

#  -------------------------------------------------------
# aggiorna aereoporti di interesse
# Serve per CAMBIARE LA LISTA (Logica intelligente: toglie vecchi, mette nuovi, tiene soglie)
# ---------------------------------------------------------
@app.route('/flights/monitor', methods=['PUT'])
def update_monitor_list():
    start_automatic_worker() 

    data = request.json or {}
    email = data.get('email')
    new_airports = data.get('airports') # La nuova lista desiderata

    if not email or not new_airports:
        return jsonify({"error": "Dati mancanti (email, airports)"}), 400
    
    # Verifica gRPC
    if not check_user_exists_grpc(email):
         return jsonify({"error": "Utente non trovato o non autorizzato"}), 404

    # Chiamata alla funzione intelligente nel DB
    success = update_user_interests(email, new_airports)

    if success:
        return jsonify({
            "message": "Lista interessi sincronizzata con successo.",
            "current_list": new_airports
        }), 200
    else:
        return jsonify({"error": "Errore durante l'aggiornamento del database"}), 500
# -------------------------------------------------
# 2) ULTIMO VOLO 
# -------------------------------------------------
@app.route('/flights/last', methods=['GET'])
def get_last_flight():
    airport = request.args.get('airport')
    flight_type = request.args.get('type')  # ARRIVAL / DEPARTURE

    if not airport:
        return jsonify({"error": "Parametro 'airport' mancante"}), 400

    airport = airport.upper()

    conn = get_db_connection()
    try:
        cur = conn.cursor()
        
       
        #  scorriamo i risultati finché non ne troviamo uno del tipo giusto.
        cur.execute("""
            SELECT flight_json, obs_time
            FROM flights
            WHERE airport_code = %s
            ORDER BY obs_time DESC
            LIMIT 50
        """, (airport,))
        
        rows = cur.fetchall()
        cur.close()
        conn.close()

        if not rows:
            return jsonify({"message": "Nessun volo trovato"}), 404

        # Scorriamo le righe trovate
        for row in rows:
            json_str, time_val = row
            flight_data = json.loads(json_str) # Convertiamo stringa -> dizionario
            
            # Se l'utente non ha chiesto un tipo specifico, o se il tipo corrisponde...
            if not flight_type or flight_data.get('type') == flight_type:
                return jsonify({
                    "airport": airport,
                    "type": flight_data.get('type'),
                    "flight": flight_data,
                    "time": time_val
                }), 200

        return jsonify({"message": "Nessun volo del tipo richiesto trovato di recente"}), 404

    except Exception as e:
        return jsonify({"error": str(e)}), 500


# -------------------------------------------------
# 3) MEDIA VOLI 
# -------------------------------------------------
@app.route('/flights/average', methods=['GET'])
def get_average():
    airport = request.args.get('airport')
    flight_type = request.args.get('type') # ARRIVAL / DEPARTURE
    days = int(request.args.get('days', 7))

    if not airport:
        return jsonify({"error": "Parametro 'airport' mancante"}), 400

    airport = airport.upper()
    limit_date = datetime.now() - timedelta(days=days)

    conn = get_db_connection()
    try:
        cur = conn.cursor()
        
        # Scarichiamo i JSON dei voli dell'ultimo periodo
        cur.execute("""
            SELECT flight_json
            FROM flights
            WHERE airport_code = %s AND obs_time >= %s
        """, (airport, limit_date))
        
        rows = cur.fetchall()
        cur.close()
        conn.close()

        total_flights = 0
        
        # Contiamo i voli
        for row in rows:
            flight_data = json.loads(row[0]) # Convertiamo stringa -> dizionario
            
            # Filtriamo: conto questo volo solo se il tipo corrisponde (o se non c'è filtro)
            if not flight_type or flight_data.get('type') == flight_type:
                total_flights += 1

        average = round(total_flights / days, 2) if days > 0 else 0

        return jsonify({
            "airport": airport,
            "days": days,
            "type": flight_type or "ALL",
            "total_flights": total_flights,
            "average_flights_per_day": average
        }), 200

    except Exception as e:
        return jsonify({"error": str(e)}), 500


# -------------------------------------------------
# AVVIO SERVER
# -------------------------------------------------
if __name__ == '__main__':
    event_thread = threading.Thread(target=listen_user_events)
    event_thread.daemon = True
    event_thread.start()
    app.run(host='0.0.0.0', port=5000)