import hashlib
from confluent_kafka import Producer
from faker import Faker
import json, time, random, uuid
from datetime import datetime, timezone
fake = Faker('fr_FR')
BROKER = 'localhost:9092'
TOPIC = 'transactions'
# Liste de comptes (certains seront des fraudeurs)
ACCOUNTS = [f'SN_{i:04d}' for i in range(1, 51)]
FRAUD_ACCOUNTS = ['SN_0042', 'SN_0007', 'SN_0013'] # comptes suspects

conf = {
         'bootstrap.servers': BROKER,
        
        }

producer = Producer(conf)

LOCATIONS = {
    "Dakar": (14.7167, -17.4677),
    "Thiès": (14.7886, -16.9240),
    "Saint-Louis": (16.0326, -16.4818),
    "Kaolack": (14.1519, -16.0726),
    "Touba": (14.8667, -15.8833),
    "Diourbel": (14.6540, -16.2347),
    "Ziguinchor": (12.5681, -16.2733),
    "Tambacounda": (13.7707, -13.6673),
    "Fatick": (14.3390, -16.4120),
    "Louga": (15.6187, -16.2244)
}

def get_partition(sender_id, nombre_partition):
    digest = hashlib.md5(sender_id.encode('utf-8')).hexdigest() # calcul de la valeur de hash et conversion en hexadécimal
    return int(digest, 16) % nombre_partition # calcul de la partition


def resolve_partition_count():
    try:
        metadata = producer.list_topics(timeout=5) # la liste des topics et partitions actuels
        topic_metadata = metadata.topics.get(TOPIC) # les données du topic transactions
        if topic_metadata is not None:
            return len(topic_metadata.partitions) # le nombre de partitions actuelles
    except Exception as exc:
        print(f'[WARN] Impossible de récupérer le nombre de partitions pour {TOPIC}: {exc}')
    return 3 # par défaut 3 partitions

PARTITION_COUNT = resolve_partition_count()


def delivery_report(err, msg):
    if err:
        print(f'[ERREUR] Livraison échouée : {err}')
    else:
        print(f'[OK] Topic={msg.topic()} | Partition={msg.partition()} | Sender={msg.key().decode()} | Offset={msg.offset()}')
def generate_transaction(fraud=False):
    
    sender = random.choice(FRAUD_ACCOUNTS if fraud else ACCOUNTS)
    amount = random.randint(800_000, 2_000_000) if fraud else random.randint(500,150_000)
    location = random.choice(list(LOCATIONS.keys()))
    return {
        'transaction_id': str(uuid.uuid4()),
        'timestamp': datetime.now(timezone.utc).isoformat(),
        'sender_id':sender,
        'receiver_id': random.choice(ACCOUNTS),
        'amount_fcfa': amount,
        'location': location,
        'latitude': LOCATIONS[location][0],
        'longitude': LOCATIONS[location][1],
        'transaction_type': random.choice(['P2P', 'PAIEMENT_MARCHAND', 'RETRAIT']),
        'is_flagged' : True if fraud else False # si la transaction est suspecte
        }

print('=== WaveGuard Producer démarré === Ctrl+C pour arrêter')


#la fonction permets d'envoyer les données a kafka
def generate_transactions(is_fraud):
    tx = generate_transaction(fraud=is_fraud)
    partition = get_partition(tx['sender_id'], PARTITION_COUNT)
    producer.produce(
            TOPIC,
            key=tx['sender_id'].encode(), # la clé de la transaction
            partition=partition, # la partition de destination
            value=json.dumps(tx).encode(),
            callback=delivery_report
            )
    producer.poll(0)

try:
    while True:
        # Injection de fraude : 10% de chance d'envoyer une transaction suspecte
        is_fraud = random.random() < 0.10
        # if FRAUD_ACCOUNTS envoient des bursts : 8 transactions en rafale espacées de seulement 50ms
        if is_fraud:
            for _ in range(8): # 8 transactions en rafale espacées de seulement 50ms
                generate_transactions(is_fraud)
                time.sleep(0.05) # ~50ms
        else :
            generate_transactions(is_fraud)
            time.sleep(random.uniform(0.05, 0.3)) # ~5 à 20 tx/sec
except KeyboardInterrupt:
    print('Arrêt du producer...')
    producer.flush()