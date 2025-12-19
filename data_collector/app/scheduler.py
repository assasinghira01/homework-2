import time
import requests
import json
import sys
import os
from datetime import datetime
from confluent_kafka import Producer  # <--- AGGIUNTO PER KAFKA
from app.database import get_db_connection
from app.circuit_breaker import CircuitBreaker, CircuitBreakerOpenException # <--- AGGIUNTO PER BREAKER

# --- CREDENZIALI ---
CLIENT_ID = 'assasinghira01-api-client'
CLIENT_SECRET = 'okhqfTE8qOh4XMoyIn8xd4VUEPjvKBNZ'

# --- URL ---
URL_TOKEN = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"
URL_ARRIVAL = "https://opensky-network.org/api/flights/arrival"
URL_DEPARTURE = "https://opensky-network.org/api/flights/departure"

# --- CONFIGURAZIONE KAFKA (AGGIUNTO) ---
KAFKA_TOPIC = "to-alert-system"
KAFKA_CONF = {
    'bootstrap.servers': 'kafka:9092',
    'client.id': 'data-collector-producer',
    'retries': 3
}

# --- CONFIGURAZIONE CIRCUIT BREAKER (AGGIUNTO) ---
# Usiamo recovery_timeout=30 e sleep=10 per testare velocemente il blocco
opensky_breaker = CircuitBreaker(
    failure_threshold=3, 
    recovery_timeout=300,  
    expected_exception=Exception
)

def debug_log(msg):
    """Stampa immediata senza buffer"""
    print(f"[DEBUG] {msg}", file=sys.stdout)
    sys.stdout.flush()

# --- FUNZIONI KAFKA (AGGIUNTO) ---
def delivery_report(err, msg):
    if err is not None:
        debug_log(f"Kafka Error: {err}")

_producer = None
def get_kafka_producer():
    global _producer
    if _producer: return _producer
    try:
        _producer = Producer(KAFKA_CONF)
        debug_log("Kafka Producer pronto")
        return _producer
    except Exception as e:
        debug_log(f"Kafka non disponibile: {e}")
        return None

# --- TOKEN ---
def get_access_token():
    try:
        payload = {'grant_type': 'client_credentials', 'client_id': CLIENT_ID, 'client_secret': CLIENT_SECRET}
        r = requests.post(URL_TOKEN, data=payload, timeout=10)
        if r.status_code == 200:
            return r.json().get('access_token')
        else:
            debug_log(f"Errore Token: {r.status_code}")
            return None
    except Exception as e:
        debug_log(f"Eccezione Token: {e}")
        return None

# --- WRAPPER PER CIRCUIT BREAKER  ---
def safe_opensky_call(url, params, headers):
    r = requests.get(url, params=params, headers=headers, timeout=15)
    if r.status_code == 200:
        return r.json()
    # Se riceviamo 429 (Too Many Requests) o 5xx, lanciamo eccezione per il Breaker
    if r.status_code in (429, 500, 502, 503):
        raise Exception(f"OpenSky error {r.status_code}")
    return []

# --- WORKER PRINCIPALE  ---
def fetch_opensky_data():
    debug_log("WORKER AVVIATO. Entro nel loop.")
    current_token = None
    
    while True:
        try:
            debug_log("--- Inizio Ciclo ---")
            
            # 1. Recupero aeroporti 
            conn = get_db_connection()
            if not conn:
                time.sleep(5)
                continue
            cur = conn.cursor()
            cur.execute("SELECT DISTINCT airport_code FROM interests")
            airports = [row[0] for row in cur.fetchall()]
            cur.close()
            conn.close()

            if not airports:
                debug_log("Nessun aeroporto. Dormo 30s.")
                time.sleep(30)
                continue

            # 2. Token
            current_token = get_access_token()
            if not current_token:
                time.sleep(60)
                continue

            headers = {'Authorization': f'Bearer {current_token}'}
            kafka = get_kafka_producer() # Prendo il producer
            
            now_ts = int(time.time())
            end_ts = now_ts - 86400      
            begin_ts = end_ts - 7200   

            for airport in airports:
                flights_found = []
                debug_log(f"Analizzo {airport}...")

                # --- 3. CHIAMATE API ---
                try:
                    params = {"airport": airport, "begin": begin_ts, "end": end_ts}
                    
                    # Chiamo ARRIVI tramite Breaker
                    arrivals = opensky_breaker.call(safe_opensky_call, URL_ARRIVAL, params, headers)
                    for f in arrivals: f['type'] = 'ARRIVAL'; flights_found.append(f)
                    
                    time.sleep(2) # Rispetto rate limit
                    
                    # Chiamo PARTENZE tramite Breaker
                    departures = opensky_breaker.call(safe_opensky_call, URL_DEPARTURE, params, headers)
                    for f in departures: f['type'] = 'DEPARTURE'; flights_found.append(f)

                except CircuitBreakerOpenException:
                    debug_log("CIRCUIT IS OPEN. Salto chiamata API.")
                    # Non facciamo break qui, proviamo il prossimo aeroporto (o dormiamo)
                    # per vedere l'effetto, interrompiamo il ciclo aeroporti
                    break 
                except Exception as e:
                    debug_log(f"Errore API (Failure count: {opensky_breaker.failure_count}): {e}")

                # --- 4. SALVATAGGIO DB ---
                saved_count = 0
                if flights_found:
                    conn = get_db_connection()
                    cur = conn.cursor()
                    for f in flights_found:
                        unique_id = f"{f.get('icao24')}_{f.get('lastSeen')}_{f.get('type')}"
                        try:
                            cur.execute("""
                                INSERT INTO flights (airport_code, flight_json, obs_time, unique_flight_id)
                                VALUES (%s, %s, %s, %s)
                                ON CONFLICT (unique_flight_id) DO NOTHING
                            """, (airport, json.dumps(f), datetime.utcnow(), unique_id))
                            if cur.rowcount > 0: saved_count += 1
                        except Exception as e:
                            debug_log(f"Errore SQL: {e}")
                    conn.commit()
                    cur.close()
                    conn.close()

                debug_log(f"💾 Salvati {saved_count} su {len(flights_found)} trovati.")

                # --- 5. INVIO KAFKA ---
                if kafka and (len(flights_found) >=0):
                    msg_payload = {
                        "airport": airport,
                        "total": len(flights_found),
                        "new": saved_count,
                        "timestamp": time.time()
                    }
                    try:
                        # Confluent vuole i bytes
                        kafka.produce(KAFKA_TOPIC, value=json.dumps(msg_payload).encode('utf-8'), callback=delivery_report)
                        kafka.poll(0)
                        debug_log("📨 Inviato a Kafka")
                    except Exception as kerr:
                        debug_log(f"Errore Kafka: {kerr}")

                time.sleep(2)

            # Flush Kafka a fine ciclo aeroporti
            if kafka: kafka.flush(timeout=2)

        except Exception as e:
            debug_log(f"ERRORE CRITICO: {e}")

        
        debug_log("Fine ciclo. aspetto 60 secondi...") 
        time.sleep(60)