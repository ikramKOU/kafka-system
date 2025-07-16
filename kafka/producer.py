# from confluent_kafka import Producer
# import numpy as np
# import json
# import time
# import socket

# # Configuration Kafka pour Windows
# conf = {
#     'bootstrap.servers': 'localhost:9092',
#     'client.id': socket.gethostname()
# }
# producer = Producer(conf)
# TOPIC = 'sensor-data'

# def generate_window():
#     """Génère une fenêtre synthétique: 60 pas x 52 capteurs"""
#     return np.random.rand(60, 52).tolist()

# def delivery_report(err, msg):
#     if err:
#         print(f'Erreur: {err}')
#     else:
#         print(f'Message envoyé: {msg.topic()} [{msg.partition()}]')

# try:
#     while True:
#         # Génération données
#         window = generate_window()
#         message = {
#             'timestamp': time.time(),
#             'window': window
#         }
        
#         # Envoi à Kafka
#         producer.produce(
#             TOPIC,
#             key=str(time.time_ns()),
#             value=json.dumps(message),
#             callback=delivery_report
#         )
        
#         # Toutes les 5 secondes
#         time.sleep(5)
#         producer.flush()

# except KeyboardInterrupt:
#     print("Producteur arrêté")
















# from confluent_kafka import Producer
# import pandas as pd
# import numpy as np
# import json
# import time
# import socket
# import os

# # Configuration Kafka
# conf = {
#     'bootstrap.servers': 'localhost:9092',
#     'client.id': socket.gethostname()
# }
# producer = Producer(conf)
# TOPIC = 'sensor-data'

# # Paramètres
# CSV_PATH = 'data/sensor.csv'   # ← ton vrai dataset ici
# WINDOW_SIZE = 10                    # nombre de lignes par fenêtre
# STEP_SIZE = 1                       # optionnel : avancer de 1 ligne à chaque fenêtre

# # Chargement dataset
# df = pd.read_csv(CSV_PATH)
# data_matrix = df.values
# total_rows = data_matrix.shape[0]

# # Générateur de fenêtres
# def window_generator(data, size, step):
#     for i in range(0, len(data) - size + 1, step):
#         yield data[i:i + size]

# def delivery_report(err, msg):
#     if err:
#         print(f'❌ Erreur d’envoi: {err}')
#     else:
#         print(f'✅ Message envoyé: {msg.topic()} [{msg.partition()}]')

# try:
#     for window in window_generator(data_matrix, WINDOW_SIZE, STEP_SIZE):
#         message = {
#             'timestamp': time.time(),
#             'window': window.tolist()
#         }

#         producer.produce(
#             TOPIC,
#             key=str(time.time_ns()),
#             value=json.dumps(message),
#             callback=delivery_report
#         )
#         producer.flush()
#         time.sleep(5)  # pause de 5s entre les envois

# except KeyboardInterrupt:
#     print("⛔ Producteur arrêté")

# except FileNotFoundError:
#     print(f"❌ Fichier introuvable : {CSV_PATH}")


# from confluent_kafka import Producer
# import pandas as pd
# import numpy as np
# import json
# import time
# import socket

# conf = {
#     'bootstrap.servers': 'localhost:9092',
#     'client.id': socket.gethostname(),
#     'message.max.bytes': 10485760  # Taille max du message augmentée
# }
# producer = Producer(conf)
# TOPIC = 'sensor-data'

# CSV_PATH = '../data/sensor.csv'
# WINDOW_SIZE = 10  # taille de la fenêtre, adaptée à ton modèle
# STEP_SIZE = 1

# # Lecture des données
# df = pd.read_csv(CSV_PATH)

# # Nettoyage : supprimer sensor_15
# if 'sensor_15' in df.columns:
#     df = df.drop(columns=['sensor_15'])

# # Conversion machine_status en binaire 1 = NORMAL, 0 sinon
# def convert_status(status):
#     return 1 if status == 'NORMAL' else 0

# if 'machine_status' in df.columns:
#     df['machine_status'] = df['machine_status'].apply(convert_status)

# # Remplacer non numériques par 0 et convertir en float32
# df = df.apply(pd.to_numeric, errors='coerce').fillna(0).astype(np.float32)

# data_matrix = df.values

# def window_generator(data, size, step):
#     for i in range(0, len(data) - size + 1, step):
#         window = data[i:i + size]
#         yield window

# def delivery_report(err, msg):
#     if err:
#         print(f'❌ Erreur d\'envoi: {err}')
#     else:
#         print(f'✅ Message envoyé: {msg.topic()} [{msg.partition()}]')

# try:
#     for i, window in enumerate(window_generator(data_matrix, WINDOW_SIZE, STEP_SIZE)):
#         message = {
#             'timestamp': time.time(),
#             'window': window.tolist(),  # fenêtre brute (10 x features)
#             'window_index': i
#         }
#         producer.produce(
#             TOPIC,
#             key=str(time.time_ns()),
#             value=json.dumps(message),
#             callback=delivery_report
#         )
#         producer.flush()
#         print(f"Fenêtre {i}: Shape={window.shape}, Min={window.min():.2f}, Max={window.max():.2f}")
#         time.sleep(3)

# except KeyboardInterrupt:
#     print("⛔ Producteur arrêté")
# except FileNotFoundError:
#     print(f"❌ Fichier introuvable : {CSV_PATH}")
# except Exception as e:
#     print(f"❌ Erreur inattendue: {str(e)}")

# ;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;


# from confluent_kafka import Producer
# import pandas as pd
# import numpy as np
# import json
# import time
# import socket

# conf = {
#     'bootstrap.servers': 'localhost:9092',
#     'client.id': socket.gethostname(),
#     'message.max.bytes': 10485760  # augmenter la taille max des messages
# }
# # producer = Producer(conf)
# # TOPIC = 'sensor-data'
# producer = Producer(conf)
# TOPIC= 'alertes-data'

# def send_alert_kafka(message_alert):
#     try:
#         producer.produce(
#             TOPIC,
#             value=message_alert.encode('utf-8'),
#             callback=lambda err, msg: print(
#                 f"✅ Alerte envoyée: {msg.topic()} [{msg.partition()}]" if not err else f"❌ Erreur: {err}"
#             )
#         )
#         producer.flush()
#     except Exception as e:
#         print(f"❌ Erreur envoi alerte Kafka: {e}")
# CSV_PATH = '../data/sensor.csv'
# WINDOW_SIZE = 10  # Fenêtre = 10 lignes
# STEP_SIZE = 1

# # Chargement du CSV
# df = pd.read_csv(CSV_PATH)

# # Supprimer sensor_15 et timestamp (timestamp exclu du modèle)
# for col in ['sensor_15', 'timestamp']:
#     if col in df.columns:
#         df = df.drop(columns=[col])

# # Convertir machine_status en binaire (1 = NORMAL, 0 = BROKEN/RECOVERING)
# def convert_status(status):
#     return 1 if status == 'NORMAL' else 0

# if 'machine_status' in df.columns:
#     df['machine_status'] = df['machine_status'].apply(convert_status)

# # Conversion des valeurs en float32 (valeurs manquantes remplacées par 0)
# df = df.apply(pd.to_numeric, errors='coerce').fillna(0).astype(np.float32)

# # Data matrix finale (en gardant machine_status)
# data_matrix = df.values

# def window_generator(data, size, step):
#     for i in range(0, len(data) - size + 1, step):
#         window = data[i:i + size]
#         yield window

# def delivery_report(err, msg):
#     if err:
#         print(f'❌ Erreur d\'envoi: {err}')
#     else:
#         print(f'✅ Message envoyé: {msg.topic()} [{msg.partition()}]')

# try:
#     for i, window in enumerate(window_generator(data_matrix, WINDOW_SIZE, STEP_SIZE)):
#         message = {
#             'window_index': i,
#             'window': window.tolist()  # fenêtre 10xN
#         }
#         print(f"Envoi fenêtre {i}, shape: {window.shape}")
#         producer.produce(
#             TOPIC,
#             key=str(time.time_ns()),
#             value=json.dumps(message),
#             callback=delivery_report
#         )
#         producer.flush()
#         print(f"Fenêtre {i}: Shape={window.shape}, Type={window.dtype}")
#         time.sleep(1)

# except KeyboardInterrupt:
#     print("⛔ Producteur arrêté")
# except FileNotFoundError:
#     print(f"❌ Fichier introuvable : {CSV_PATH}")
# except Exception as e:
#     print(f"❌ Erreur inattendue: {str(e)}")



# from confluent_kafka import Producer
# import pandas as pd
# import numpy as np
# import json
# import time
# import socket

# conf = {
#     'bootstrap.servers': 'localhost:9092',
#     'client.id': socket.gethostname(),
#     'message.max.bytes': 10485760  # augmenter la taille max des messages
# }
# producer = Producer(conf)
# TOPIC = 'sensor-data'

# CSV_PATH = '../data/sensor.csv'
# WINDOW_SIZE = 10  # Fenêtre = 10 lignes
# STEP_SIZE = 1

# # Liste des colonnes à exclure (timestamp, sensor_15)
# EXCLUDE_COLS = ['timestamp', 'sensor_15']

# # Charger le CSV
# df = pd.read_csv(CSV_PATH)

# # Supprimer colonnes inutiles
# df = df.drop(columns=[col for col in EXCLUDE_COLS if col in df.columns])

# # Convertir machine_status en binaire
# def convert_status(status):
#     return 1 if status == 'NORMAL' else 0

# if 'machine_status' in df.columns:
#     df['machine_status'] = df['machine_status'].apply(convert_status)

# # Conversion des valeurs en float32, remplacer NaN par 0
# df = df.apply(pd.to_numeric, errors='coerce').fillna(0).astype(np.float32)

# # Liste complète des colonnes (après nettoyage)
# all_columns = list(df.columns)

# # Data matrix finale
# data_matrix = df.values

# def window_generator(data, size, step):
#     for i in range(0, len(data) - size + 1, step):
#         window = data[i:i + size]
#         yield window

# def delivery_report(err, msg):
#     if err:
#         print(f'❌ Erreur d\'envoi: {err}')
#     else:
#         print(f'✅ Message envoyé: {msg.topic()} [{msg.partition()}]')

# try:
#     for i, window in enumerate(window_generator(data_matrix, WINDOW_SIZE, STEP_SIZE)):
#         message = {
#             'window_index': i,
#             'window': window.tolist(),  # fenêtre 10xN
#             'columns': all_columns       # on envoie aussi les noms colonnes pour le consumer
#         }
#         producer.produce(
#             TOPIC,
#             key=str(time.time_ns()),
#             value=json.dumps(message),
#             callback=delivery_report
#         )
#         producer.flush()
#         print(f"Fenêtre {i}: Shape={window.shape}, Type={window.dtype}")
#         time.sleep(3)

# except KeyboardInterrupt:
#     print("⛔ Producteur arrêté")
# except FileNotFoundError:
#     print(f"❌ Fichier introuvable : {CSV_PATH}")
# except Exception as e:
#     print(f"❌ Erreur inattendue: {str(e)}")








# # producer.py likan

# from confluent_kafka import Producer
# import pandas as pd
# import numpy as np
# import json
# import time
# import socket

# conf = {
#     'bootstrap.servers': 'localhost:9092',
#     'client.id': socket.gethostname(),
#     'message.max.bytes': 10485760
# }
# producer = Producer(conf)
# TOPIC = 'sensor-data'

# CSV_PATH = '../data/sensor.csv'
# WINDOW_SIZE = 10
# STEP_SIZE = 1

# # Charger CSV
# df = pd.read_csv(CSV_PATH)

# # Supprimer colonnes inutiles
# for col in ['sensor_15', 'timestamp']:
#     if col in df.columns:
#         df = df.drop(columns=[col])

# def convert_status(status):
#     return 1 if status == 'NORMAL' else 0

# if 'machine_status' in df.columns:
#     df['machine_status'] = df['machine_status'].apply(convert_status)

# df = df.apply(pd.to_numeric, errors='coerce').fillna(0).astype(np.float32)
# data_matrix = df.values

# def window_generator(data, size, step):
#     for i in range(0, len(data) - size + 1, step):
#         yield data[i:i + size]

# def delivery_report(err, msg):
#     if err:
#         print(f'❌ Erreur d\'envoi: {err}')
#     else:
#         print(f'✅ Message envoyé: {msg.topic()} [{msg.partition()}]')

# try:
#     for i, window in enumerate(window_generator(data_matrix, WINDOW_SIZE, STEP_SIZE)):
#         message = {
#             'window_index': i,
#             'window': window.tolist()
#         }
#         producer.produce(
#             TOPIC,
#             key=str(time.time_ns()),
#             value=json.dumps(message),
#             callback=delivery_report
#         )
#         producer.flush()
#         print(f"✅ Fenêtre {i} envoyée, shape={window.shape}")
#         time.sleep(1)

# except KeyboardInterrupt:
#     print("⛔ Producteur arrêté")
# except FileNotFoundError:
#     print(f"❌ Fichier introuvable : {CSV_PATH}")
# except Exception as e:
#     print(f"❌ Erreur inattendue: {str(e)}")





from confluent_kafka import Producer
import pandas as pd
import numpy as np
import json
import time
import socket

conf = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': socket.gethostname(),
    'message.max.bytes': 10485760
}
producer = Producer(conf)
TOPIC = 'sensor-data'

CSV_PATH = '../data/sensor.csv'
WINDOW_SIZE = 10
STEP_SIZE = 1

# Chargement CSV
df = pd.read_csv(CSV_PATH)
df.drop(columns=['sensor_15', 'timestamp'], inplace=True, errors='ignore')

def convert_status(status):
    return 1 if status == 'NORMAL' else 0

if 'machine_status' in df.columns:
    df['machine_status'] = df['machine_status'].apply(convert_status)

df = df.apply(pd.to_numeric, errors='coerce').fillna(0).astype(np.float32)
data_matrix = df.values

# Générateur de fenêtres
def window_generator(data, size, step):
    for i in range(0, len(data) - size + 1, step):
        yield data[i:i + size]

def delivery_report(err, msg):
    if err:
        print(f'❌ Erreur d\'envoi: {err}')
    else:
        print(f'✅ Message envoyé: {msg.topic()} [{msg.partition()}]')

# Débit
count = 0
start_time = time.time()

try:
    for i, window in enumerate(window_generator(data_matrix, WINDOW_SIZE, STEP_SIZE)):
        message = {
            'window_index': i,
            'window': window.tolist(),
            'sent_timestamp': time.time()
        }

        producer.produce(
            TOPIC,
            key=str(time.time_ns()),
            value=json.dumps(message),
            callback=delivery_report
        )

        producer.flush()

        count += 1
        if time.time() - start_time >= 1:
            print(f"📊 Débit Producer : {count} msg/s")
            count = 0
            start_time = time.time()

        print(f"✅ Fenêtre {i} envoyée, shape={window.shape}")
        time.sleep(1)

except KeyboardInterrupt:
    print("⛔ Producteur arrêté")
except FileNotFoundError:
    print(f"❌ Fichier introuvable : {CSV_PATH}")
except Exception as e:
    print(f"❌ Erreur inattendue: {str(e)}")


# producer.py-------------------------------------------------------------------------------------------------------------

# from confluent_kafka import Producer
# import pandas as pd
# import numpy as np
# import json
# import time
# import socket

# # Config Kafka
# conf = {
#     'bootstrap.servers': 'localhost:9092',
#     'client.id': socket.gethostname(),
#     'message.max.bytes': 10485760
# }
# producer = Producer(conf)
# TOPIC = 'sensor-data'

# # ✅ Données brutes, sans prétraitement
# CSV_PATH = '../data/sensor.csv'
# WINDOW_SIZE = 10
# STEP_SIZE = 1

# # Lecture du CSV sans traitement
# df = pd.read_csv(CSV_PATH)

# # Suppression uniquement si les colonnes sont inutiles (tu peux adapter)
# df = df.drop(columns=[col for col in ['sensor_15', 'timestamp'] if col in df.columns])

# # Juste conversion en float sans toucher au reste
# df = df.astype(np.float32).fillna(0)
# data_matrix = df.values

# def window_generator(data, size, step):
#     for i in range(0, len(data) - size + 1, step):
#         yield data[i:i + size]

# def delivery_report(err, msg):
#     if err:
#         print(f'❌ Erreur d\'envoi: {err}')
#     else:
#         print(f'✅ Message envoyé: {msg.topic()} [{msg.partition()}]')

# try:
#     for i, window in enumerate(window_generator(data_matrix, WINDOW_SIZE, STEP_SIZE)):
#         message = {
#             'window_index': i,
#             'window': window.tolist()
#         }
#         producer.produce(
#             TOPIC,
#             key=str(time.time_ns()),
#             value=json.dumps(message),
#             callback=delivery_report
#         )
#         producer.flush()
#         print(f"✅ Fenêtre {i} envoyée, shape={window.shape}")
#         time.sleep(1)

# except KeyboardInterrupt:
#     print("⛔ Producteur arrêté")
# except FileNotFoundError:
#     print(f"❌ Fichier introuvable : {CSV_PATH}")
# except Exception as e:
#     print(f"❌ Erreur inattendue: {str(e)}")
