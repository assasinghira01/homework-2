import json
import sys
import time
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic  #

# --- CONFIGURAZIONE ---
KAFKA_BROKER = 'kafka:9092'
TOPIC_ALARM = 'to-notifier'
GROUP_ID = 'notification-group'

def ensure_topic_exists():
    
    
    #Controlla se il topic esiste. Se non c'è, lo crea automaticamente.
    
    print(f"[INIT]  Controllo esistenza topic '{TOPIC_ALARM}'...", file=sys.stdout)
    
    admin_client = AdminClient({'bootstrap.servers': KAFKA_BROKER})
    
    # Definiamo il nuovo topic 
    topic_list = [NewTopic(TOPIC_ALARM, num_partitions=1, replication_factor=1)]

    # Proviamo a crearlo
    fs = admin_client.create_topics(topic_list)

    # Aspettiamo il risultato per ogni topic
    for topic, f in fs.items():
        try:
            f.result()  # Se non da errore, è stato creato
            print(f"[INIT]  Topic '{topic}' creato con successo!", file=sys.stdout)
        except Exception as e:
            # Se esiste andiamo avanti
          pass

def send_email_simulation(alert_data):
    """ Simula l'invio mail """
    user_email = alert_data.get('email', 'Sconosciuto')
    airport = alert_data.get('airport', '???')
    message_body = alert_data.get('message', 'Nessun messaggio')
    count = alert_data.get('current_flights', 0)
    threshold = alert_data.get('threshold', 0)
    
    print("\n" + "█" * 60, file=sys.stdout)
    print(f"[EMAIL SENT SUCCESSFULLY]", file=sys.stdout)
    print(f"   To:      {user_email}", file=sys.stdout)
    print(f"   From:    noreply@opensky-alert.com", file=sys.stdout)
    print(f"   Subject:  ALERT TRAFFICO AEREO: {airport}", file=sys.stdout)
    print("-" * 60, file=sys.stdout)
    print(f"   {message_body}", file=sys.stdout)
    print(f"   (Dati tecnici: Rilevati {count} | Soglia impostata {threshold})", file=sys.stdout)
    print("█" * 60 + "\n", file=sys.stdout)
    sys.stdout.flush()

def start_notifier():
    # PASSO 1: Assicuriamoci che il topic esista PRIMA di ascoltare
    ensure_topic_exists()

    print("[NOTIFIER] Avvio sistema di notifica...", file=sys.stdout)

    conf = {
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': GROUP_ID,
        'auto.offset.reset': 'latest'
    }

    consumer = Consumer(conf)
    consumer.subscribe([TOPIC_ALARM])

    print(f"[NOTIFIER] In attesa di messaggi su '{TOPIC_ALARM}'...", file=sys.stdout)
    sys.stdout.flush()

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error():
                print(f"[NOTIFIER]  Errore Kafka: {msg.error()}", file=sys.stdout)
                continue

            try:
                value = json.loads(msg.value().decode('utf-8'))
                send_email_simulation(value)
            except Exception as e:
                print(f"[NOTIFIER]  Errore parsing messaggio: {e}", file=sys.stdout)

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

if __name__ == "__main__":
    time.sleep(10) # Aspetta kafka
    start_notifier()