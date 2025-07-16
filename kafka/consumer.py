# from confluent_kafka import Consumer, KafkaException
# import numpy as np
# import json
# import sys

# # Configuration Kafka
# conf = {
#     'bootstrap.servers': 'localhost:9092',
#     'group.id': 'anomaly-group',
#     'auto.offset.reset': 'earliest'
# }
# consumer = Consumer(conf)
# TOPIC = 'sensor-data'
# consumer.subscribe([TOPIC])

# # Capteurs LSTM (exemple)
# LSTM_SENSORS = [0, 3, 5, 7, 10, 12, 15, 18, 21]  # 9 indices

# def mock_cnn(data):
#     return np.random.rand()

# def mock_lstm(data):
#     return np.random.rand()

# def final_classifier(p_cnn, p_lstm):
#     return (p_cnn + p_lstm) / 2

# def log_alert(timestamp, proba):
#     print(f"ALERTE [{timestamp}] - Probabilité: {proba:.4f}")
#     with open("alerts.log", "a") as f:
#         f.write(f"{timestamp},{proba}\n")

# try:
#     while True:
#         msg = consumer.poll(timeout=5.0)
#         if msg is None:
#             continue
#         if msg.error():
#             if msg.error().code() == KafkaException._PARTITION_EOF:
#                 continue
#             else:
#                 print(msg.error())
#                 break

#         # Traitement du message
#         try:
#             data = json.loads(msg.value())
#             window = np.array(data['window'])
            
#             # Extraction features
#             cnn_data = window
#             lstm_data = window[:, LSTM_SENSORS]
            
#             # Prédictions
#             p_cnn = mock_cnn(cnn_data)
#             p_lstm = mock_lstm(lstm_data)
#             p_final = final_classifier(p_cnn, p_lstm)
            
#             # Alerte
#             if p_final > 0.75:
#                 log_alert(data['timestamp'], p_final)
                
#         except Exception as e:
#             print(f"Erreur traitement: {e}")

# except KeyboardInterrupt:
#     print("Arrêt consommateur")
# finally:
#     consumer.close()

# from confluent_kafka import Consumer, KafkaException
# import numpy as np
# import json
# import sys
# from UnifiedClassifier import UnifiedClassifier

# # Configuration Kafka
# conf = {
#     'bootstrap.servers': 'localhost:9092',
#     'group.id': 'anomaly-group',
#     'auto.offset.reset': 'earliest'
# }
# consumer = Consumer(conf)
# TOPIC = 'sensor-data'
# consumer.subscribe([TOPIC])

# # Capteurs LSTM (exemple)
# LSTM_SENSORS = [0, 3, 5, 7, 10, 12, 15, 18, 21]  # 9 indices

# # Chargement des modèles réels
# classifier = UnifiedClassifier(
#     lstm_model_path="models/lstm_cluster_0.keras",
#     cnn_model_path="models/model_cnn_v6_10_11_minmaxscaler.keras",
#     tree_classifier_path="models/tree_classifier.pkl"
# )

# # Logger d'alerte
# def log_alert(timestamp, proba):
#     print(f"⚠️ ALERTE [{timestamp}] - Probabilité: {proba:.4f}")
#     with open("alerts.log", "a") as f:
#         f.write(f"{timestamp},{proba}\n")

# try:
#     while True:
#         msg = consumer.poll(timeout=5.0)
#         if msg is None:
#             continue
#         if msg.error():
#             if msg.error().code() == KafkaException._PARTITION_EOF:
#                 continue
#             else:
#                 print(msg.error())
#                 break

#         # Traitement du message
#         try:
#             data = json.loads(msg.value())
#             window = np.array(data['window'])  # shape = (n_steps, n_features)

#             # Préparation des données
#             cnn_input = window.reshape(1, window.shape[0], window.shape[1])
#             lstm_input = window[:, LSTM_SENSORS].reshape(1, window.shape[0], len(LSTM_SENSORS))

#             # Combinaison dans le classifieur
#             # Tu peux ajuster UnifiedClassifier si tu veux gérer deux entrées séparées
#             # Ici, on suppose que le même X est utilisé pour les deux
#             prediction = classifier.predict(cnn_input)  # ← cnn_input utilisé ici
#             prob = prediction[0] if hasattr(prediction, '__len__') else prediction

#             # Alerte si nécessaire
#             if prob > 0.75:
#                 log_alert(data['timestamp'], prob)

#         except Exception as e:
#             print(f"❌ Erreur traitement: {e}")

# except KeyboardInterrupt:
#     print("⛔ Arrêt consommateur")
# finally:
#     consumer.close()


# from confluent_kafka import Consumer, KafkaException
# import numpy as np
# import json
# import sys
# import os
# import datetime
# import time  # import manquant pour time.time()

# # Configuration des paths
# sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

# from models.UnifiedClassifier import UnifiedClassifier

# conf = {
#     'bootstrap.servers': 'localhost:9092',
#     'group.id': 'anomaly-group',
#     'auto.offset.reset': 'earliest',
#     'fetch.message.max.bytes': 10485760
# }
# consumer = Consumer(conf)
# TOPIC = 'sensor-data'
# consumer.subscribe([TOPIC])

# # Capteurs utilisés pour le LSTM (indices corrects)
# LSTM_SENSORS = [0, 1, 2, 3, 4, 6, 7, 8, 9, 10, 11, 12]

# # Initialisation du classifieur
# # classifier = UnifiedClassifier(
# #     lstm_model_path="models/lstm_cluster_0.keras",
# #     cnn_model_path="models/model_cnn_v6_10_11_minmaxscaler.keras",
# #     tree_classifier_path="models/tree_classifier.pkl"
# # )
# base_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'models'))

# classifier = UnifiedClassifier(
#     lstm_model_path=os.path.join(base_dir, "lstm_cluster_0.keras"),
#     cnn_model_path=os.path.join(base_dir, "model_cnn_v6_10_11_minmaxscaler.keras"),
#     tree_classifier_path=os.path.join(base_dir, "tree_classifier.pkl")
# )
# def log_alert(timestamp, proba):
#     ts_readable = datetime.datetime.fromtimestamp(timestamp).strftime('%Y-%m-%d %H:%M:%S')
#     print(f"⚠️ ALERTE [{ts_readable}] - Probabilité: {proba:.4f}")
#     with open("alerts.log", "a") as f:
#         f.write(f"{ts_readable},{proba}\n")

# def validate_window(window):
#     if not isinstance(window, np.ndarray):
#         window = np.array(window)
#     if window.dtype != np.float32:
#         window = window.astype(np.float32)
#     expected_shape = (60, 52)
#     if window.shape != expected_shape:
#         print(f"⚠️ Shape incorrecte: {window.shape} vs attendu {expected_shape}")
#         if window.size == 60 * 52:
#             window = window.reshape(expected_shape)
#         else:
#             raise ValueError(f"Taille inattendue: {window.size} éléments")
#     return window

# try:
#     while True:
#         msg = consumer.poll(timeout=5.0)
#         if msg is None:
#             continue
#         if msg.error():
#             if msg.error().code() == KafkaException._PARTITION_EOF:
#                 continue
#             else:
#                 print(f"❌ Erreur Kafka: {msg.error()}")
#                 break

#         try:
#             data = json.loads(msg.value())
#             window_data = data['window']

#             window = validate_window(window_data)

#             print(f"Reçu fenêtre {data.get('window_index', '?')}: "
#                   f"Shape={window.shape}, Type={window.dtype}, "
#                   f"Min={window.min():.2f}, Max={window.max():.2f}")

#             cnn_input = window.reshape(1, 60, 52)
#             lstm_input = window[:, LSTM_SENSORS].reshape(1, 60, len(LSTM_SENSORS))

#             # Ici on passe les deux inputs à la méthode predict
#             prob = classifier.predict(cnn_input, lstm_input)[0]

#             if prob > 0.75:
#                 log_alert(data['timestamp'], prob)

#         except Exception as e:
#             print(f"❌ Erreur traitement: {str(e)}")
#             error_filename = f"error_message_{int(time.time())}.json"
#             with open(error_filename, "w") as f:
#                 json.dump(data, f)

# except KeyboardInterrupt:
#     print("⛔ Arrêt consommateur")
# finally:
#     consumer.close()

# import json
# import numpy as np
# from kafka import KafkaConsumer
# import tensorflow as tf
# import joblib

# # Mapping machine_status si besoin (ici déjà converti dans producer)
# # mais on vérifie au cas où
# def convert_status(val):
#     if val == 1 or val == 'NORMAL':
#         return 1
#     return 0

# def preprocess_window(raw_window):
#     processed_rows = []
#     for row in raw_window:
#         features = []
#         for key, val in row.items():
#             if key == 'timestamp':
#                 continue  # ignore timestamp
#             if key == 'machine_status':
#                 # conversion binaire
#                 features.append(1 if val in ['Normal', 'NORMAL'] else 0)
#             else:
#                 try:
#                     features.append(float(val))
#                 except:
#                     # tu peux afficher ou gérer les erreurs ici
#                     print(f"Erreur conversion valeur {val} pour {key}")
#                     features.append(0.0)
#         processed_rows.append(features)
#     arr = np.array(processed_rows, dtype=np.float32)
#     # vérifier que arr.shape == (10, 12) par exemple, sinon raise Exception
#     return arr


# def main():
#     # Charger les modèles
#     print("Chargement des modèles...")
#     lstm_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
#     cnn_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
#     bagging_model = joblib.load(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')

#     print("Modèles chargés.")

#     consumer = KafkaConsumer(
#         'sensor-data',
#         bootstrap_servers=['localhost:9092'],
#         auto_offset_reset='earliest',
#         enable_auto_commit=True,
#         group_id='consumer-group-1',
#         value_deserializer=lambda x: json.loads(x.decode('utf-8'))
#     )

#     print("En attente de messages...")

#     for message in consumer:
#         try:
#             raw_window = message.value['window']  # la fenêtre brute (list of lists)
#             input_data = preprocess_window(raw_window)  # shape (1, 10, n_features)

#             # Prédictions intermédiaires
#             lstm_pred_prob = lstm_model.predict(input_data)
#             lstm_pred = (lstm_pred_prob > 0.5).astype(int)

#             cnn_pred_prob = cnn_model.predict(input_data)
#             cnn_pred = (cnn_pred_prob > 0.5).astype(int)

#             # Combinaison des prédictions pour le modèle bagging
#             # On concatène en vecteur 1D la sortie des 2 modèles
#             combined_features = np.concatenate([lstm_pred.flatten(), cnn_pred.flatten()]).reshape(1, -1)

#             # Prédiction finale avec le modèle bagging
#             final_pred = bagging_model.predict(combined_features)

#             print(f"Prédiction finale: {final_pred}")

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# if __name__ == "__main__":
#     main()



# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf

# # Charger les modèles
# #     # Charger les modèles
# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')

# print("Modèles chargés.")

# TOPIC = 'sensor-data'

# consumer = KafkaConsumer(
#     TOPIC,
#     bootstrap_servers=['localhost:9092'],
#     auto_offset_reset='earliest',
#     enable_auto_commit=True,
#     group_id='consumer-group-1',
#     value_deserializer=lambda x: json.loads(x.decode('utf-8'))
# )

# Pour info, dimensions attendues : kkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkk


# LSTM_WINDOW_SIZE = 10
# LSTM_FEATURES = 12
# CNN_FEATURES = 51
# def preprocess_for_lstm(window):
#     arr = np.array(window, dtype=np.float32)  # window shape (10, 49)
#     if arr.shape[0] != 10:
#         raise ValueError(f"Longueur fenêtre inattendue pour LSTM: {arr.shape[0]}, attendu: 10")
#     # Extraire les 12 colonnes utilisées par LSTM (indices dans cnn_features)
#     lstm_indices = [cnn_features.index(f) for f in lstm_features]
#     lstm_data = arr[:, lstm_indices]
#     if lstm_data.shape != (10, 12):
#         raise ValueError(f"Shape fenêtre inattendue pour LSTM: {lstm_data.shape}")
#     return lstm_data

# def preprocess_for_cnn(window):
#     arr = np.array(window, dtype=np.float32)
#     if arr.shape[0] != LSTM_WINDOW_SIZE:
#         raise ValueError(f"Longueur fenêtre inattendue pour CNN: {arr.shape[0]}, attendu: {LSTM_WINDOW_SIZE}")
#     if arr.shape[1] != CNN_FEATURES:
#         raise ValueError(f"Nombre de features inattendu pour CNN: {arr.shape[1]}, attendu: {CNN_FEATURES}")
#     return arr



# def main():
#     print("En attente de messages Kafka...")

#     for message in consumer:
#         try:
#             window = message.value['window']  # Liste 10xN

#             # Préparation des entrées
#             lstm_input = preprocess_for_lstm(window)
#             cnn_input = preprocess_for_cnn(window)

#             # Reshape pour batch dimension
#             lstm_input = np.expand_dims(lstm_input, axis=0)  # (1,10,12)
#             cnn_input = np.expand_dims(cnn_input, axis=0)    # (1,10,52)

#             # Prédictions modèles individuels
#             lstm_pred_prob = lstm_model.predict(lstm_input)
#             lstm_pred = (lstm_pred_prob > 0.5).astype(int)

#             cnn_pred_prob = cnn_model.predict(cnn_input)
#             cnn_pred = (cnn_pred_prob > 0.5).astype(int)

#             # Combinaison features pour modèle bagging
#             # Exemple : concaténation des probabilités prédites
#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)  # 1 ligne, n colonnes

#             # Prédiction finale
#             final_pred = bagging_model.predict(combined_features)

#             print(f"Prédiction finale: {final_pred}")

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# if __name__ == "__main__":
#     main()
 # """"""""""""""""""""""""""""""""""""""""""""""""""semble correct 

# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf

# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("Modèles chargés.")

# TOPIC = 'sensor-data'

# consumer = KafkaConsumer(
#     TOPIC,
#     bootstrap_servers=['localhost:9092'],
#     auto_offset_reset='earliest',
#     enable_auto_commit=True,
#     group_id='consumer-group-1',
#     value_deserializer=lambda x: json.loads(x.decode('utf-8'))
# )

# lstm_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09', 
#     'sensor_10', 'sensor_11', 'sensor_12'
# ]

# cnn_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#     'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#     'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#     'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#     'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#     'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#     'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#     'sensor_47', 'sensor_48', 'sensor_49',
#     'sensor_50_51'
# ]

# def preprocess_window(window, selected_features):
#     # Si le window est une liste de listes (pas de dictionnaire)
#     if isinstance(window[0], list):
#         return np.array(window, dtype=np.float32)[:, :len(selected_features)]
    
#     # Sinon, cas classique (dict)
#     data = []
#     for timestep in window:
#         row = [timestep.get(feat, 0) for feat in selected_features]
#         data.append(row)
#     return np.array(data, dtype=np.float32)


# def preprocess_for_lstm(window):
   
#     return preprocess_window(window, lstm_features)

# def preprocess_for_cnn(window):
    
#     return preprocess_window(window, cnn_features)

# def main():
#     print("En attente de messages Kafka...")
#     for message in consumer:
#         try:
#             data = message.value
#             window = data['window']  
            
#             # Préparation des entrées
#             lstm_input = preprocess_for_lstm(window)
#             cnn_input = preprocess_for_cnn(window)

#             # Reshape pour batch dimension (batch, timesteps, features)
#             lstm_input = np.expand_dims(lstm_input, axis=0)  # (1, 10, 12)
#             cnn_input = np.expand_dims(cnn_input, axis=0)    # (1, 10, 49)

#             # Prédictions modèles individuels
#             lstm_pred_prob = lstm_model.predict(lstm_input)
#             cnn_pred_prob = cnn_model.predict(cnn_input)

#             # Combinaison des probabilités pour modèle bagging
#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)

#             final_pred = bagging_model.predict(combined_features)

#             print(f"Prédiction finale: {final_pred}")

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# if __name__ == "__main__":
#     main()

# ------------------------------------------------------------ hada imkn fih do
# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf

# from datetime import datetime, timedelta
# import os

# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("Modèles chargés.")

# TOPIC = 'sensor-data'

# consumer = KafkaConsumer(
#     TOPIC,
#     bootstrap_servers=['127.0.0.1:9092'],
#     auto_offset_reset='earliest',
#     enable_auto_commit=True,
#     group_id='consumer-group-1',
#     value_deserializer=lambda x: json.loads(x.decode('utf-8'))
# )

# lstm_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09', 
#     'sensor_10', 'sensor_11', 'sensor_12'
# ]

# cnn_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#     'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#     'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#     'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#     'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#     'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#     'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#     'sensor_47', 'sensor_48', 'sensor_49',
#     'sensor_50_51'
# ]

# def preprocess_window(window, selected_features):
#     if isinstance(window[0], list):
#         return np.array(window, dtype=np.float32)[:, :len(selected_features)]
    
#     data = []
#     for timestep in window:
#         row = [timestep.get(feat, 0) for feat in selected_features]
#         data.append(row)
#     return np.array(data, dtype=np.float32)

# def preprocess_for_lstm(window):
#     return preprocess_window(window, lstm_features)

# def preprocess_for_cnn(window):
#     return preprocess_window(window, cnn_features)

# anomalie_count = 0

# # Chemin absolu vers le fichier alerts.log
# alerts_log_path = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\alerts.log'

# def main():
#     global anomalie_count
#     print("En attente de messages Kafka...")
#     for message in consumer:
#         try:
#             data = message.value
#             window = data['window']

#             lstm_input = preprocess_for_lstm(window)
#             cnn_input = preprocess_for_cnn(window)

#             lstm_input = np.expand_dims(lstm_input, axis=0)  # (1, 10, 12)
#             cnn_input = np.expand_dims(cnn_input, axis=0)    # (1, 10, 49)

#             lstm_pred_prob = lstm_model.predict(lstm_input)
#             cnn_pred_prob = cnn_model.predict(cnn_input)

#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)

#             final_pred = bagging_model.predict(combined_features)

#             now = datetime.now()

#             if final_pred[0] == 1:
#                 print(f"{now} - ✅ État normal.")
#             else:
#                 anomalie_count += 1
#                 anomaly_time = now + timedelta(minutes=11)
#                 message_alert = (
#                     f"{now.strftime('%Y-%m-%d %H:%M:%S')} - 🚨 Anomalie #{anomalie_count} détectée ! "
#                     f"Prévue pour : {anomaly_time.strftime('%Y-%m-%d %H:%M:%S')}\n"
#                 )
#                 print(message_alert.strip())

#                 with open(alerts_log_path, mode='a', encoding='utf-8') as log_file:
#                     log_file.write(message_alert)

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# if __name__ == "__main__":
#     main()

#---------------------------------------- mamt2kdach wch shih  -----------------

# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf

# from datetime import datetime, timedelta
# from collections import deque
# import os

# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("Modèles chargés.")

# TOPIC = 'sensor-data'
# # consumer = KafkaConsumer(
# #     TOPIC,
# #     bootstrap_servers=['localhost:9092'],
# #     auto_offset_reset='earliest',
# #     enable_auto_commit=True,
# #     group_id='consumer-group-1',
# #     value_deserializer=lambda x: json.loads(x.decode('utf-8'))
# # )
# consumer = KafkaConsumer(
#     TOPIC,
#     bootstrap_servers=['127.0.0.1:9092'],  # explicitement IPv4
#     auto_offset_reset='earliest',
#     enable_auto_commit=True,
#     group_id='consumer-group-1',
#     value_deserializer=lambda x: json.loads(x.decode('utf-8'))
# )
# lstm_features = [ 'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#                   'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09', 
#                   'sensor_10', 'sensor_11', 'sensor_12' ]

# cnn_features = [ 'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#                  'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#                  'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#                  'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#                  'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#                  'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#                  'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#                  'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#                  'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#                  'sensor_47', 'sensor_48', 'sensor_49', 'sensor_50_51' ]

# def preprocess_window(window, selected_features):
#     if isinstance(window[0], list):
#         return np.array(window, dtype=np.float32)[:, :len(selected_features)]
#     return np.array([[t.get(f, 0) for f in selected_features] for t in window], dtype=np.float32)

# def preprocess_for_lstm(window): return preprocess_window(window, lstm_features)
# def preprocess_for_cnn(window): return preprocess_window(window, cnn_features)

# alerts_log_path = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\alerts.log'
# cooldown_period = 30  # secondes
# last_alert_time = None
# anomalie_count = 0

# # Pour mesurer la fréquence des messages
# message_times = deque()

# def log_frequency(current_time):
#     message_times.append(current_time)
#     while message_times and (current_time - message_times[0]).total_seconds() > 10:
#         message_times.popleft()
#     frequency = len(message_times) / 10  # msg/sec
#     print(f"Fréquence des messages : {frequency:.2f} msg/sec")

# def main():
#     global last_alert_time, anomalie_count

#     print("En attente de messages Kafka...")

#     for message in consumer:
#         try:
#             now = datetime.now()
#             log_frequency(now)  # fréquence des messages

#             data = message.value
#             window = data['window']

#             # Préparation des données pour les modèles
#             lstm_input = np.expand_dims(preprocess_for_lstm(window), axis=0)
#             cnn_input = np.expand_dims(preprocess_for_cnn(window), axis=0)

#             # Prédictions
#             lstm_pred_prob = lstm_model.predict(lstm_input)
#             cnn_pred_prob = cnn_model.predict(cnn_input)

#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)

#             final_pred = bagging_model.predict(combined_features)

#             # Si état normal
#             if final_pred[0] == 1:
#                 print(f"{now.strftime('%Y-%m-%d %H:%M:%S')} - ✅ État normal.")
#                 continue

#             # Sinon anomalie détectée
#             if last_alert_time is None or (now - last_alert_time).total_seconds() > cooldown_period:
#                 anomalie_count += 1
#                 last_alert_time = now
#                 anomaly_time = now + timedelta(minutes=11)

#                 message_alert = (
#                     f"{now.strftime('%Y-%m-%d %H:%M:%S')} - 🚨 Anomalie #{anomalie_count} détectée ! "
#                     f"Prévue pour : {anomaly_time.strftime('%Y-%m-%d %H:%M:%S')}\n"
#                 )
#                 print(message_alert.strip())

#                 with open(alerts_log_path, 'a', encoding='utf-8') as log_file:
#                     log_file.write(message_alert)
#             else:
#                 print(f"{now.strftime('%Y-%m-%d %H:%M:%S')} - ⚠️ Anomalie ignorée (cooldown actif).")

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# if __name__ == "__main__":
#     main()





#hada ghir amelioration lilfo9 
# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf

# from datetime import datetime, timedelta
# from collections import deque
# import os

# # === Chargement des modèles ===
# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("Modèles chargés.")

# # === Configuration Kafka ===
# TOPIC = 'sensor-data'
# consumer = KafkaConsumer(
#     TOPIC,
#     bootstrap_servers=['127.0.0.1:9092'],
#     auto_offset_reset='earliest',
#     enable_auto_commit=True,
#     group_id='consumer-group-1',
#     value_deserializer=lambda x: json.loads(x.decode('utf-8'))
# )

# # === Capteurs sélectionnés ===
# lstm_features = [ 'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#                   'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09', 
#                   'sensor_10', 'sensor_11', 'sensor_12' ]

# cnn_features = [ 'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#                  'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#                  'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#                  'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#                  'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#                  'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#                  'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#                  'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#                  'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#                  'sensor_47', 'sensor_48', 'sensor_49', 'sensor_50_51' ]

# # === Fonctions de prétraitement ===
# def preprocess_window(window, selected_features):
#     if isinstance(window[0], list):
#         return np.array(window, dtype=np.float32)[:, :len(selected_features)]
#     return np.array([[t.get(f, 0) for f in selected_features] for t in window], dtype=np.float32)

# def preprocess_for_lstm(window): return preprocess_window(window, lstm_features)
# def preprocess_for_cnn(window): return preprocess_window(window, cnn_features)

# # === Configuration des logs ===
# alerts_log_path = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\alerts.log'
# prediction_log_path = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\all_predictions.log'
# cooldown_period = 30  # secondes
# last_alert_time = None
# anomalie_count = 0

# # Pour mesurer la fréquence des messages
# message_times = deque()

# def log_frequency(current_time):
#     message_times.append(current_time)
#     while message_times and (current_time - message_times[0]).total_seconds() > 10:
#         message_times.popleft()
#     frequency = len(message_times) / 10  # msg/sec
#     print(f"Fréquence des messages : {frequency:.2f} msg/sec")

# # === Boucle principale ===
# def main():
#     global last_alert_time, anomalie_count

#     print("En attente de messages Kafka...")

#     for message in consumer:
#         try:
#             now = datetime.now()
#             log_frequency(now)

#             data = message.value
#             window = data['window']

#             # Préparation des données
#             lstm_input = np.expand_dims(preprocess_for_lstm(window), axis=0)
#             cnn_input = np.expand_dims(preprocess_for_cnn(window), axis=0)

#             # Prédictions LSTM + CNN
#             lstm_pred_prob = lstm_model.predict(lstm_input)
#             cnn_pred_prob = cnn_model.predict(cnn_input)

#             # Combinaison pour bagging classifier
#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)

#             final_pred = bagging_model.predict(combined_features)

#             # Logging optionnel de toutes les prédictions
#             with open(prediction_log_path, 'a', encoding='utf-8') as f:
#                 f.write(f"{now.isoformat()},{final_pred[0]}\n")

#             # Affichage des résultats
#             pred_label = int(final_pred[0])
#             if pred_label == 1:
#                 print(f"{now.strftime('%Y-%m-%d %H:%M:%S')} - ✅ État normal. (Prédiction: {pred_label})")
#                 continue
#             else:
#                 if last_alert_time is None or (now - last_alert_time).total_seconds() > cooldown_period:
#                     anomalie_count += 1
#                     last_alert_time = now
#                     anomaly_time = now + timedelta(minutes=11)

#                     message_alert = (
#                         f"{now.strftime('%Y-%m-%d %H:%M:%S')} - 🚨 Anomalie #{anomalie_count} détectée ! "
#                         f"Prévue pour : {anomaly_time.strftime('%Y-%m-%d %H:%M:%S')}\n"
#                     )
#                     print(message_alert.strip())

#                     with open(alerts_log_path, 'a', encoding='utf-8') as log_file:
#                         log_file.write(message_alert)
#                 else:
#                     print(f"{now.strftime('%Y-%m-%d %H:%M:%S')} - ⚠️ Anomalie ignorée (cooldown actif).")

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# # === Exécution ===
# if __name__ == "__main__":
#     main()

############lfo9ani khdam 
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf
# import json
# import time

# from datetime import datetime, timedelta
# from collections import deque
# import os

# # → Importer la fonction d'envoi Kafka pour alertes
# from alertes_producer import send_alert_kafka

# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("✅ Modèles chargés.")

# TOPIC = 'sensor-data'

# consumer = KafkaConsumer(
#     TOPIC,
#     bootstrap_servers=['127.0.0.1:9092'],
#     auto_offset_reset='earliest',
#     enable_auto_commit=True,
#     group_id='consumer-group-1',
#     value_deserializer=lambda x: json.loads(x.decode('utf-8'))
# )

# lstm_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12'
# ]

# cnn_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#     'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#     'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#     'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#     'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#     'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#     'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#     'sensor_47', 'sensor_48', 'sensor_49', 'sensor_50_51'
# ]

# def preprocess_window(window, selected_features):
#     if isinstance(window[0], list):
#         return np.array(window, dtype=np.float32)[:, :len(selected_features)]
#     return np.array([
#         [t.get(f, 0) for f in selected_features]
#         for t in window
#     ], dtype=np.float32)

# def preprocess_for_lstm(window):
#     return preprocess_window(window, lstm_features)

# def preprocess_for_cnn(window):
#     return preprocess_window(window, cnn_features)

# alerts_log_path = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\alerts.log'
# cooldown_period = 30  # secondes
# last_alert_time = None
# anomalie_count = 0

# # Pour mesurer la fréquence des messages
# message_times = deque()

# def log_frequency(current_time):
#     message_times.append(current_time)
#     while message_times and (current_time - message_times[0]).total_seconds() > 10:
#         message_times.popleft()
#     frequency = len(message_times) / 10  # msg/sec
#     print(f"📈 Fréquence des messages : {frequency:.2f} msg/sec")

# def main():
#     global last_alert_time, anomalie_count

#     print("🎯 En attente de messages Kafka...")

#     for message in consumer:
#         try:
#             now = datetime.now()
#             log_frequency(now)

#             data = message.value

#             if 'window' not in data:
#                 print(f"❌ Message sans clé 'window'. Ignoré. Data: {data}")
#                 continue

#             window = data['window']

#             # Préparation des données pour les modèles
#             lstm_input = np.expand_dims(preprocess_for_lstm(window), axis=0)
#             cnn_input = np.expand_dims(preprocess_for_cnn(window), axis=0)

#             # Prédictions
#             lstm_pred_prob = lstm_model.predict(lstm_input, verbose=0)
#             cnn_pred_prob = cnn_model.predict(cnn_input, verbose=0)

#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)

#             final_pred = bagging_model.predict(combined_features)

#             if final_pred[0] == 1:
#                 print(f"{now.strftime('%Y-%m-%d %H:%M:%S')} - ✅ État normal.")
#                 continue

#             # Sinon anomalie détectée
#             if last_alert_time is None or (now - last_alert_time).total_seconds() > cooldown_period:
#                 anomalie_count += 1
#                 last_alert_time = now
#                 anomaly_time = now + timedelta(minutes=11)

#                 message_alert = (
#                     f"{now.strftime('%Y-%m-%d %H:%M:%S')} - 🚨 Anomalie #{anomalie_count} détectée ! "
#                     f"Prévue pour : {anomaly_time.strftime('%Y-%m-%d %H:%M:%S')}"
#                 )
#                 print(message_alert)

#                 # Envoi vers le topic alertes-data
#                 send_alert_kafka(message_alert)

#                 # Optionnel : log local
#                 with open(alerts_log_path, 'a', encoding='utf-8') as log_file:
#                     log_file.write(message_alert + "\n")

#             else:
#                 print(f"{now.strftime('%Y-%m-%d %H:%M:%S')} - ⚠️ Anomalie ignorée (cooldown actif).")

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# if __name__ == "__main__":
#     main()
# la3la9a hada lilfo9 
# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf

# from datetime import datetime, timedelta
# import os

# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("Modèles chargés.")

# TOPIC = 'sensor-data'

# consumer = KafkaConsumer(
#     TOPIC,
#     bootstrap_servers=['127.0.0.1:9092'],
#     auto_offset_reset='earliest',
#     enable_auto_commit=True,
#     group_id='consumer-group-1',
#     value_deserializer=lambda x: json.loads(x.decode('utf-8'))
# )

# lstm_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09', 
#     'sensor_10', 'sensor_11', 'sensor_12'
# ]

# cnn_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#     'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#     'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#     'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#     'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#     'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#     'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#     'sensor_47', 'sensor_48', 'sensor_49',
#     'sensor_50_51'
# ]

# def preprocess_window(window, selected_features):
#     if isinstance(window[0], list):
#         return np.array(window, dtype=np.float32)[:, :len(selected_features)]
    
#     data = []
#     for timestep in window:
#         row = [timestep.get(feat, 0) for feat in selected_features]
#         data.append(row)
#     return np.array(data, dtype=np.float32)

# def preprocess_for_lstm(window):
#     return preprocess_window(window, lstm_features)

# def preprocess_for_cnn(window):
#     return preprocess_window(window, cnn_features)

# anomalie_count = 0

# # Chemin absolu vers le fichier alerts.log
# alerts_log_path = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\alerts.log'

# def main():
#     global anomalie_count
#     print("En attente de messages Kafka...")
#     for message in consumer:
#         try:
#             data = message.value
#             window = data['window']

#             lstm_input = preprocess_for_lstm(window)
#             cnn_input = preprocess_for_cnn(window)

#             lstm_input = np.expand_dims(lstm_input, axis=0)  # (1, 10, 12)
#             cnn_input = np.expand_dims(cnn_input, axis=0)    # (1, 10, 49)

#             lstm_pred_prob = lstm_model.predict(lstm_input)
#             cnn_pred_prob = cnn_model.predict(cnn_input)

#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)

#             final_pred = bagging_model.predict(combined_features)

#             now = datetime.now()

#             if final_pred[0] == 1:
#                 print(f"{now} - ✅ État normal.")
#             else:
#                 anomalie_count += 1
#                 anomaly_time = now + timedelta(minutes=11)
#                 message_alert = (
#                     f"{now.strftime('%Y-%m-%d %H:%M:%S')} - 🚨 Anomalie #{anomalie_count} détectée ! "
#                     f"Prévue pour : {anomaly_time.strftime('%Y-%m-%d %H:%M:%S')}\n"
#                 )
#                 print(message_alert.strip())

#                 with open(alerts_log_path, mode='a', encoding='utf-8') as log_file:
#                     log_file.write(message_alert)

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# if __name__ == "__main__":
#     main()

#illogic
# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf
# import time
# from datetime import datetime, timedelta
# import os

# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("Modèles chargés.")

# TOPIC = 'sensor-data'

# consumer = KafkaConsumer(
#     TOPIC,
#     bootstrap_servers=['127.0.0.1:9092'],
#     auto_offset_reset='earliest',
#     enable_auto_commit=True,
#     group_id='consumer-group-1',
#     value_deserializer=lambda x: json.loads(x.decode('utf-8'))
# )

# lstm_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09', 
#     'sensor_10', 'sensor_11', 'sensor_12'
# ]

# cnn_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#     'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#     'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#     'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#     'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#     'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#     'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#     'sensor_47', 'sensor_48', 'sensor_49',
#     'sensor_50_51'
# ]

# def preprocess_window(window, selected_features):
#     if isinstance(window[0], list):
#         return np.array(window, dtype=np.float32)[:, :len(selected_features)]
    
#     data = []
#     for timestep in window:
#         row = [timestep.get(feat, 0) for feat in selected_features]
#         data.append(row)
#     return np.array(data, dtype=np.float32)

# def preprocess_for_lstm(window):
#     return preprocess_window(window, lstm_features)

# def preprocess_for_cnn(window):
#     return preprocess_window(window, cnn_features)

# anomalie_count = 0
# last_anomaly_time = None
# cooldown_seconds = 60  # délai entre deux alertes

# alerts_log_path = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\alerts.log'

# def main():
#     global anomalie_count, last_anomaly_time
#     print("🟢 En attente de messages Kafka...")

#     for message in consumer:
#         try:
#             time.sleep(5)  # attendre avant traitement
#             now = datetime.now()  # décalé ici pour que le cooldown fonctionne vraiment

#             data = message.value
#             window = data['window']

#             # Ajout d'une pause à chaque boucle

#             lstm_input = np.expand_dims(preprocess_for_lstm(window), axis=0)
#             cnn_input = np.expand_dims(preprocess_for_cnn(window), axis=0)

#             lstm_pred_prob = lstm_model.predict(lstm_input)
#             cnn_pred_prob = cnn_model.predict(cnn_input)

#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)

#             final_pred = bagging_model.predict(combined_features)

#             now = datetime.now()

#             if final_pred[0] == 0:
#                 print(f"{now} - ✅ État normal.")
#             else:
#                 if last_anomaly_time is None or (now - last_anomaly_time).total_seconds() > cooldown_seconds:
#                     anomalie_count += 1
#                     last_anomaly_time = now
#                     anomaly_time = now + timedelta(minutes=11)

#                     message_alert = (
#                         f"{now.strftime('%Y-%m-%d %H:%M:%S')} - 🚨 Anomalie #{anomalie_count} détectée ! "
#                         f"Prévue pour : {anomaly_time.strftime('%Y-%m-%d %H:%M:%S')}\n"
#                     )
#                     print(message_alert.strip())

#                     with open(alerts_log_path, mode='a', encoding='utf-8') as log_file:
#                         log_file.write(message_alert)
#                 else:
#                     print(f"{now} - ⚠️ Anomalie ignorée (cooldown actif).")

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# if __name__ == "__main__":
#     main()











# # # consumer.py

# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf

# from datetime import datetime, timedelta
# import os

# # ✅ Import de la fonction d’envoi Kafka
# from alertes_producer import send_alert_kafka

# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("✅ Modèles chargés.")

# TOPIC = 'sensor-data'

# consumer = KafkaConsumer(
#     TOPIC,
#     bootstrap_servers=['127.0.0.1:9092'],
#     auto_offset_reset='earliest',
#     enable_auto_commit=True,
#     group_id='consumer-group-1',
#     value_deserializer=lambda x: json.loads(x.decode('utf-8'))
# )

# lstm_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12'
# ]

# cnn_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#     'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#     'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#     'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#     'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#     'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#     'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#     'sensor_47', 'sensor_48', 'sensor_49',
#     'sensor_50_51'
# ]

# def preprocess_window(window, selected_features):
#     if isinstance(window[0], list):
#         return np.array(window, dtype=np.float32)[:, :len(selected_features)]

#     data = []
#     for timestep in window:
#         row = [timestep.get(feat, 0) for feat in selected_features]
#         data.append(row)
#     return np.array(data, dtype=np.float32)

# def preprocess_for_lstm(window):
#     return preprocess_window(window, lstm_features)

# def preprocess_for_cnn(window):
#     return preprocess_window(window, cnn_features)

# anomalie_count = 0

# alerts_log_path = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\alerts.log'

# def main():
#     global anomalie_count

#     print("🎯 En attente de messages Kafka...")

#     for message in consumer:
#         try:
#             data = message.value
#             window = data['window']

#             lstm_input = np.expand_dims(preprocess_for_lstm(window), axis=0)
#             cnn_input = np.expand_dims(preprocess_for_cnn(window), axis=0)

#             lstm_pred_prob = lstm_model.predict(lstm_input)
#             cnn_pred_prob = cnn_model.predict(cnn_input)

#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)

#             final_pred = bagging_model.predict(combined_features)

#             now = datetime.now()

#             if final_pred[0] == 1:
#                 print(f"{now} - ✅ État normal.")
#                 continue

#             anomalie_count += 1
#             anomaly_time = now + timedelta(minutes=11)

#             message_alert = (
#                 f"{now.strftime('%Y-%m-%d %H:%M:%S')} - 🚨 Anomalie #{anomalie_count} détectée ! "
#                 f"Prévue pour : {anomaly_time.strftime('%Y-%m-%d %H:%M:%S')}"
#             )

#             print(message_alert)

#             # ✅ ENVOI VERS alertes-data
#             send_alert_kafka(message_alert)

#             with open(alerts_log_path, 'a', encoding='utf-8') as f:
#                 f.write(message_alert + "\n")

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# if __name__ == "__main__":
#     main()

##############hada lilfo9 khdam nadi 
# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf

# from datetime import datetime, timedelta
# import os
# import time
# import threading

# # ✅ Import de la fonction d'envoi Kafka
# from alertes_producer import send_alert_kafka

# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("✅ Modèles chargés.")

# TOPIC = 'sensor-data'

# consumer = KafkaConsumer(
#     TOPIC,
#     bootstrap_servers=['127.0.0.1:9092'],
#     auto_offset_reset='earliest',
#     enable_auto_commit=True,
#     group_id='consumer-group-1',
#     value_deserializer=lambda x: json.loads(x.decode('utf-8'))
# )

# lstm_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12'
# ]

# cnn_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#     'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#     'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#     'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#     'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#     'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#     'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#     'sensor_47', 'sensor_48', 'sensor_49',
#     'sensor_50_51'
# ]

# def preprocess_window(window, selected_features):
#     if isinstance(window[0], list):
#         return np.array(window, dtype=np.float32)[:, :len(selected_features)]

#     data = []
#     for timestep in window:
#         row = [timestep.get(feat, 0) for feat in selected_features]
#         data.append(row)
#     return np.array(data, dtype=np.float32)

# def preprocess_for_lstm(window):
#     return preprocess_window(window, lstm_features)

# def preprocess_for_cnn(window):
#     return preprocess_window(window, cnn_features)

# # Paramètres de gestion des alertes
# alerts_log_path = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\alerts.log'
# cooldown_period = 30  # Cooldown de 30 secondes entre les détections d'anomalies
# anomalie_count = 0
# last_alert_time = None

# # Système de file d'attente pour les alertes avec délai
# alert_queue = []
# alert_lock = threading.Lock()

# # Fonction pour envoyer les alertes après le délai
# def send_delayed_alert():
#     while True:
#         now = datetime.now()
#         with alert_lock:
#             # Vérifier les alertes prêtes à être envoyées
#             to_send = [alert for alert in alert_queue if alert['display_time'] <= now]
#             alert_queue[:] = [alert for alert in alert_queue if alert['display_time'] > now]
            
#         for alert in to_send:
#             # Envoyer l'alerte à Kafka
#             send_alert_kafka(json.dumps(alert))
#             print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - 📤 Alerte #{alert['id']} envoyée")
            
#             # Log dans le fichier
#             log_message = f"{alert['detection_time']} - 🚨 Alerte #{alert['id']} envoyée à {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
#             with open(alerts_log_path, 'a', encoding='utf-8') as f:
#                 f.write(log_message)
        
#         time.sleep(5)  # Vérifier toutes les 5 secondes

# # Démarrer le thread d'envoi d'alertes
# alert_thread = threading.Thread(target=send_delayed_alert, daemon=True)
# alert_thread.start()

# def main():
#     global anomalie_count, last_alert_time

#     print("🎯 En attente de messages Kafka...")

#     for message in consumer:
#         try:
#             data = message.value
#             window = data['window']

#             lstm_input = np.expand_dims(preprocess_for_lstm(window), axis=0)
#             cnn_input = np.expand_dims(preprocess_for_cnn(window), axis=0)

#             lstm_pred_prob = lstm_model.predict(lstm_input)
#             cnn_pred_prob = cnn_model.predict(cnn_input)

#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)

#             final_pred = bagging_model.predict(combined_features)

#             now = datetime.now()

#             if final_pred[0] == 1:
#                 print(f"{now} - ✅ État normal.")
#                 continue

#             # Gestion du cooldown
#             if last_alert_time and (now - last_alert_time).total_seconds() < cooldown_period:
#                 print(f"{now} - ⏳ Anomalie détectée mais ignorée (cooldown actif)")
#                 continue

#             # Nouvelle anomalie détectée
#             anomalie_count += 1
#             last_alert_time = now
#             anomaly_time = now + timedelta(minutes=11)
#             display_time = now + timedelta(minutes=3)  # Délai de 3 minutes avant l'envoi

#             # Création de l'objet alerte
#             alert_data = {
#                 "id": anomalie_count,
#                 "detection_time": now.strftime('%Y-%m-%d %H:%M:%S'),
#                 "anomaly_time": anomaly_time.strftime('%Y-%m-%d %H:%M:%S'),
#                 "display_time": display_time.isoformat(),
#                 "message": f"🚨 Anomalie #{anomalie_count} détectée ! Prévue pour : {anomaly_time.strftime('%Y-%m-%d %H:%M:%S')}"
#             }

#             # Ajout à la file d'attente
#             with alert_lock:
#                 alert_queue.append(alert_data)

#             print(f"{now} - ⏳ Alerte #{anomalie_count} programmée pour {display_time.strftime('%H:%M:%S')}")

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# if __name__ == "__main__":
#     main()
    # hada mafihc erreur lkn t9ill walo alerte




# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf

# from datetime import datetime, timedelta
# import os
# import time
# import threading

# from alertes_producer import send_alert_kafka

# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("✅ Modèles chargés.")

# TOPIC = 'sensor-data'

# consumer = KafkaConsumer(
#     TOPIC,
#     bootstrap_servers=['127.0.0.1:9092'],
#     auto_offset_reset='earliest',
#     enable_auto_commit=True,
#     group_id='consumer-group-1',
#     value_deserializer=lambda x: json.loads(x.decode('utf-8'))
# )

# lstm_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12'
# ]

# cnn_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#     'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#     'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#     'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#     'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#     'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#     'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#     'sensor_47', 'sensor_48', 'sensor_49',
#     'sensor_50_51'
# ]

# def preprocess_window(window, selected_features):
#     if isinstance(window[0], list):
#         return np.array(window, dtype=np.float32)[:, :len(selected_features)]

#     data = []
#     for timestep in window:
#         row = [timestep.get(feat, 0) for feat in selected_features]
#         data.append(row)
#     return np.array(data, dtype=np.float32)

# def preprocess_for_lstm(window):
#     return preprocess_window(window, lstm_features)

# def preprocess_for_cnn(window):
#     return preprocess_window(window, cnn_features)

# alerts_log_path = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\alerts.log'
# cooldown_period = 30
# anomalie_count = 0
# last_alert_time = None

# alert_queue = []
# alert_lock = threading.Lock()

# DATE_FILE = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\last_alert_date.txt'

# def load_last_alert_date():
#     if os.path.exists(DATE_FILE):
#         with open(DATE_FILE, 'r') as f:
#             return datetime.strptime(f.read().strip(), '%Y-%m-%d').date()
#     return None

# def save_last_alert_date(date_obj):
#     with open(DATE_FILE, 'w') as f:
#         f.write(date_obj.strftime('%Y-%m-%d'))

# # Chargement initial de la date
# last_alert_date_sent = load_last_alert_date()

# def send_delayed_alert():
#     while True:
#         now = datetime.now()
#         with alert_lock:
#             to_send = [alert for alert in alert_queue if alert['display_time'] <= now]
#             alert_queue[:] = [alert for alert in alert_queue if alert['display_time'] > now]

#         for alert in to_send:
#             send_alert_kafka(json.dumps(alert))
#             print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - 📤 Alerte #{alert['id']} envoyée")
#             log_message = f"{alert['detection_time']} - 🚨 Alerte #{alert['id']} envoyée à {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
#             with open(alerts_log_path, 'a', encoding='utf-8') as f:
#                 f.write(log_message)

#         time.sleep(5)

# alert_thread = threading.Thread(target=send_delayed_alert, daemon=True)
# alert_thread.start()

# def main():
#     global anomalie_count, last_alert_time, last_alert_date_sent

#     print("🎯 En attente de messages Kafka...")

#     for message in consumer:
#         try:
#             data = message.value
#             window = data['window']

#             lstm_input = np.expand_dims(preprocess_for_lstm(window), axis=0)
#             cnn_input = np.expand_dims(preprocess_for_cnn(window), axis=0)

#             lstm_pred_prob = lstm_model.predict(lstm_input)
#             cnn_pred_prob = cnn_model.predict(cnn_input)

#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)

#             final_pred = bagging_model.predict(combined_features)
#             now = datetime.now()

#             if final_pred[0] == 1:
#                 print(f"{now} - ✅ État normal.")
#                 continue

#             # Vérification de la date
#             today = now.date()
#             if last_alert_date_sent == today:
#                 print(f"{now} - ❌ Alerte déjà envoyée aujourd'hui, ignorée.")
#                 continue

#             if last_alert_time and (now - last_alert_time).total_seconds() < cooldown_period:
#                 print(f"{now} - ⏳ Anomalie détectée mais ignorée (cooldown actif)")
#                 continue

#             anomalie_count += 1
#             last_alert_time = now
#             last_alert_date_sent = today
#             save_last_alert_date(today)

#             anomaly_time = now + timedelta(minutes=11)
#             display_time = now + timedelta(minutes=3)

#             alert_data = {
#                 "id": anomalie_count,
#                 "detection_time": now.strftime('%Y-%m-%d %H:%M:%S'),
#                 "anomaly_time": anomaly_time.strftime('%Y-%m-%d %H:%M:%S'),
#                 "display_time": display_time,
#                 "message": f"🚨 Anomalie #{anomalie_count} détectée ! Prévue pour : {anomaly_time.strftime('%Y-%m-%d %H:%M:%S')}"
#             }

#             with alert_lock:
#                 alert_queue.append(alert_data)

#             print(f"{now} - ⏳ Alerte #{anomalie_count} programmée pour {display_time.strftime('%H:%M:%S')}")

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# if __name__ == "__main__":
#     main()

#imad

# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf

# from datetime import datetime, timedelta
# import os

# # ✅ Import de la fonction d’envoi Kafka
# from alertes_producer import send_alert_kafka

# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("✅ Modèles chargés.")

# TOPIC = 'sensor-data'

# consumer = KafkaConsumer(
#     TOPIC,
#     bootstrap_servers=['127.0.0.1:9092'],
#     auto_offset_reset='earliest',
#     enable_auto_commit=True,
#     group_id='consumer-group-1',
#     value_deserializer=lambda x: json.loads(x.decode('utf-8'))
# )

# lstm_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12'
# ]

# cnn_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#     'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#     'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#     'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#     'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#     'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#     'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#     'sensor_47', 'sensor_48', 'sensor_49',
#     'sensor_50_51'
# ]

# # ✅ Fichier pour enregistrer la date de la dernière alerte
# last_alert_file = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\last_alert_date.txt'
# alerts_log_path = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\alerts.log'
# anomalie_count = 0

# def load_last_alert_date():
#     if os.path.exists(last_alert_file):
#         with open(last_alert_file, 'r') as f:
#             date_str = f.read().strip()
#             return datetime.strptime(date_str, '%Y-%m-%d').date()
#     return None

# def save_last_alert_date(date_obj):
#     with open(last_alert_file, 'w') as f:
#         f.write(date_obj.strftime('%Y-%m-%d'))

# def preprocess_window(window, selected_features):
#     if isinstance(window[0], list):
#         return np.array(window, dtype=np.float32)[:, :len(selected_features)]

#     data = []
#     for timestep in window:
#         row = [timestep.get(feat, 0) for feat in selected_features]
#         data.append(row)
#     return np.array(data, dtype=np.float32)

# def preprocess_for_lstm(window):
#     return preprocess_window(window, lstm_features)

# def preprocess_for_cnn(window):
#     return preprocess_window(window, cnn_features)

# def main():
#     global anomalie_count
#     last_alert_date = load_last_alert_date()

#     print("🎯 En attente de messages Kafka...")

#     for message in consumer:
#         try:
#             data = message.value
#             window = data['window']

#             lstm_input = np.expand_dims(preprocess_for_lstm(window), axis=0)
#             cnn_input = np.expand_dims(preprocess_for_cnn(window), axis=0)

#             lstm_pred_prob = lstm_model.predict(lstm_input)
#             cnn_pred_prob = cnn_model.predict(cnn_input)

#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)

#             final_pred = bagging_model.predict(combined_features)
#             now = datetime.now()
#             today = now.date()

#             if final_pred[0] == 1:
#                 print(f"{now} - ✅ État normal.")
#                 continue

#             # ✅ Vérifie si une alerte a déjà été envoyée aujourd'hui
#             if last_alert_date == today:
#                 print(f"{now} - ⚠️ Alerte déjà envoyée aujourd'hui. Ignorée.")
#                 continue

#             anomalie_count += 1
#             anomaly_time = now + timedelta(minutes=11)

#             message_alert = (
#                 f"{now.strftime('%Y-%m-%d %H:%M:%S')} - 🚨 Anomalie #{anomalie_count} détectée ! "
#                 f"Prévue pour : {anomaly_time.strftime('%Y-%m-%d %H:%M:%S')}"
#             )

#             print(message_alert)

#             send_alert_kafka(message_alert)

#             with open(alerts_log_path, 'a', encoding='utf-8') as f:
#                 f.write(message_alert + "\n")

#             # ✅ Sauvegarde la date de la dernière alerte
#             save_last_alert_date(today)
#             last_alert_date = today

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# if __name__ == "__main__":
#     main()



# consumer.py

# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf
# from datetime import datetime, timedelta
# import os

# from alertes_producer import send_alert_kafka

# print("Chargement des modèles et scaler...")

# # Modèles
# lstm_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')

# # ✅ Charger le scaler (très important !)
# scaler = joblib.load(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\scaler_minmax.pkl')

# print("✅ Modèles et scaler chargés.")

# TOPIC = 'sensor-data'
# consumer = KafkaConsumer(
#     TOPIC,
#     bootstrap_servers=['127.0.0.1:9092'],
#     auto_offset_reset='earliest',
#     enable_auto_commit=True,
#     group_id='consumer-group-1',
#     value_deserializer=lambda x: json.loads(x.decode('utf-8'))
# )

# # Features sélectionnées
# lstm_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12'
# ]

# cnn_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#     'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#     'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#     'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#     'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#     'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#     'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#     'sensor_47', 'sensor_48', 'sensor_49',
#     'sensor_50_51'
# ]

# def preprocess_window(window, selected_features):
#     window = np.array(window, dtype=np.float32)
#     # On suppose que les colonnes sont déjà dans le bon ordre
#     return scaler.transform(window[:, :len(selected_features)])

# def preprocess_for_lstm(window):
#     return preprocess_window(window, lstm_features)

# def preprocess_for_cnn(window):
#     return preprocess_window(window, cnn_features)

# anomalie_count = 0
# alerts_log_path = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\alerts.log'

# def main():
#     global anomalie_count
#     print("🎯 En attente de messages Kafka...")

#     for message in consumer:
#         try:
#             data = message.value
#             window = data['window']

#             lstm_input = np.expand_dims(preprocess_for_lstm(window), axis=0)
#             cnn_input = np.expand_dims(preprocess_for_cnn(window), axis=0)

#             lstm_pred_prob = lstm_model.predict(lstm_input, verbose=0)
#             cnn_pred_prob = cnn_model.predict(cnn_input, verbose=0)

#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)

#             final_pred = bagging_model.predict(combined_features)
#             now = datetime.now()

#             if final_pred[0] == 1:
#                 print(f"{now} - ✅ État normal.")
#                 continue

#             anomalie_count += 1
#             anomaly_time = now + timedelta(minutes=11)

#             message_alert = (
#                 f"{now.strftime('%Y-%m-%d %H:%M:%S')} - 🚨 Anomalie #{anomalie_count} détectée ! "
#                 f"Prévue pour : {anomaly_time.strftime('%Y-%m-%d %H:%M:%S')}"
#             )

#             print(message_alert)
#             send_alert_kafka(message_alert)

#             with open(alerts_log_path, 'a', encoding='utf-8') as f:
#                 f.write(message_alert + "\n")

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# if __name__ == "__main__":
#     main()



# #15 
# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf
# from datetime import datetime, timedelta
# import os

# from alertes_producer import send_alert_kafka

# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("✅ Modèles chargés.")

# TOPIC = 'sensor-data'

# consumer = KafkaConsumer(
#     TOPIC,
#     bootstrap_servers=['127.0.0.1:9092'],
#     auto_offset_reset='earliest',
#     enable_auto_commit=True,
#     group_id='consumer-group-1',
#     value_deserializer=lambda x: json.loads(x.decode('utf-8'))
# )

# lstm_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12'
# ]

# cnn_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#     'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#     'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#     'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#     'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#     'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#     'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#     'sensor_47', 'sensor_48', 'sensor_49',
#     'sensor_50_51'
# ]

# def preprocess_window(window, selected_features):
#     if isinstance(window[0], list):
#         return np.array(window, dtype=np.float32)[:, :len(selected_features)]

#     data = []
#     for timestep in window:
#         row = [timestep.get(feat, 0) for feat in selected_features]
#         data.append(row)
#     return np.array(data, dtype=np.float32)

# def preprocess_for_lstm(window):
#     return preprocess_window(window, lstm_features)

# def preprocess_for_cnn(window):
#     return preprocess_window(window, cnn_features)

# alerts_log_path = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\alerts.log'

# # 🧠 Nouvelle logique de regroupement
# anomalie_buffer = []
# buffer_start_time = None
# ANOMALY_WINDOW_MINUTES = 15

# def flush_alert_buffer():
#     global anomalie_buffer, buffer_start_time

#     if not anomalie_buffer:
#         return

#     start_time = buffer_start_time.strftime('%Y-%m-%d %H:%M:%S')
#     end_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
#     nb_anomalies = len(anomalie_buffer)

#     message_alert = (
#         f"{end_time} - 🚨 {nb_anomalies} anomalies détectées entre {start_time} et {end_time}."
#     )

#     print(message_alert)
#     send_alert_kafka(message_alert)

#     with open(alerts_log_path, 'a', encoding='utf-8') as f:
#         f.write(message_alert + "\n")

#     anomalie_buffer = []
#     buffer_start_time = None

# def main():
#     global anomalie_buffer, buffer_start_time

#     print("🎯 En attente de messages Kafka...")

#     for message in consumer:
#         try:
#             data = message.value
#             window = data['window']

#             lstm_input = np.expand_dims(preprocess_for_lstm(window), axis=0)
#             cnn_input = np.expand_dims(preprocess_for_cnn(window), axis=0)

#             lstm_pred_prob = lstm_model.predict(lstm_input, verbose=0)
#             cnn_pred_prob = cnn_model.predict(cnn_input, verbose=0)

#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)

#             final_pred = bagging_model.predict(combined_features)
#             now = datetime.now()

#             if final_pred[0] == 1:
#                 print(f"{now} - ✅ État normal.")
#                 continue

#             # 🧠 Anomalie détectée
#             if not buffer_start_time:
#                 buffer_start_time = now

#             anomalie_buffer.append(now)

#             # Si 15 min se sont écoulées, on envoie l'alerte groupée
#             if (now - buffer_start_time) >= timedelta(minutes=ANOMALY_WINDOW_MINUTES):
#                 flush_alert_buffer()

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# if __name__ == "__main__":
#     try:
#         main()
#     finally:
#         flush_alert_buffer()  # S'assurer d'envoyer ce qui reste si on quitte









# # consumer.py
# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf
# from datetime import datetime, timedelta
# from alertes_producer import send_alert_kafka

# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("✅ Modèles chargés.")

# # Configuration des features
# lstm_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12'
# ]

# cnn_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#     'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#     'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#     'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#     'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#     'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#     'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#     'sensor_47', 'sensor_48', 'sensor_49', 'sensor_50_51'
# ]

# def preprocess_window(window, selected_features):
#     """Prétraite les données pour les modèles"""
#     if isinstance(window[0], list):
#         return np.array(window, dtype=np.float32)[:, :len(selected_features)]

#     data = []
#     for timestep in window:
#         row = [timestep.get(feat, 0) for feat in selected_features]
#         data.append(row)
#     return np.array(data, dtype=np.float32)

# def preprocess_for_lstm(window):
#     return preprocess_window(window, lstm_features)

# def preprocess_for_cnn(window):
#     return preprocess_window(window, cnn_features)

# def main():
#     """Fonction principale de consommation Kafka"""
#     global anomalie_count
    
#     # Initialisation des variables
#     last_anomaly_time = None
#     anomaly_cooldown = 60  # 60s entre 2 alertes max
#     anomalie_count = 0
#     predicted_anomaly_times = []
#     time_window_minutes = 5
#     alerts_log_path = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\alerts.log'
    
#     def already_alerted(anomaly_time):
#         """Vérifie si une anomalie similaire a déjà été alertée"""
#         for prev_time in predicted_anomaly_times:
#             diff = abs((anomaly_time - prev_time).total_seconds()) / 60.0
#             if diff <= time_window_minutes:
#                 return True
#         return False

#     # Configuration du consumer Kafka
#     consumer = KafkaConsumer(
#         'sensor-data',
#         bootstrap_servers=['127.0.0.1:9092'],
#         auto_offset_reset='earliest',
#         enable_auto_commit=True,
#         group_id='consumer-group-1',
#         value_deserializer=lambda x: json.loads(x.decode('utf-8'))
#     )

#     print("🎯 En attente de messages Kafka...")

#     for message in consumer:
#         try:
#             data = message.value
#             window = data['window']
#             now = datetime.now()

#             # Prétraitement des données
#             lstm_input = np.expand_dims(preprocess_for_lstm(window), axis=0)
#             cnn_input = np.expand_dims(preprocess_for_cnn(window), axis=0)

#             # Prédictions des modèles
#             lstm_pred_prob = lstm_model.predict(lstm_input)
#             cnn_pred_prob = cnn_model.predict(cnn_input)

#             # Combinaison des features
#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)

#             # Prédiction finale
#             final_pred = bagging_model.predict(combined_features)

#             if final_pred[0] == 1:
#                 print(f"{now} - ✅ État normal.")
#                 continue

#             anomaly_time = now + timedelta(minutes=11)

#             # Vérification des alertes récentes
#             if already_alerted(anomaly_time):
#                 print(f"{now} - 🔁 Anomalie déjà prévue autour de {anomaly_time}. Ignorée.")
#                 continue

#             # Traitement de la nouvelle anomalie
#             predicted_anomaly_times.append(anomaly_time)
#             anomalie_count += 1

#             message_alert = (
#                 f"{now.strftime('%Y-%m-%d %H:%M:%S')} - 🚨 Anomalie #{anomalie_count} détectée ! "
#                 f"Prévue pour : {anomaly_time.strftime('%Y-%m-%d %H:%M:%S')}"
#             )

#             print(message_alert)
#             send_alert_kafka(message_alert)
#             # asyncio.run(send_alert_to_dashboard(message_alert)) 

#             # Log dans le fichier
#             with open(alerts_log_path, 'a', encoding='utf-8') as f:
#                 f.write(message_alert + "\n")

#             # Nettoyage des anciennes prédictions
#             predicted_anomaly_times = [
#                 t for t in predicted_anomaly_times
#                 if t > now - timedelta(minutes=time_window_minutes)
#             ]

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

            
#         async def send_alert_to_dashboard(alert_data):
#             try:
#                 async with websockets.connect("ws://localhost:8080/ws-alerts") as ws:
#                     await ws.send(json.dumps(alert_data))
#             except Exception as e:
#                 print(f"⚠️ Impossible d'envoyer l'alerte: {e}")

#         # Modifiez la section d'alerte existante :
#         # message_alert = {
#         #     "type": "alert",
#         #     "id": anomalie_count,
#         #     "predicted_time": anomaly_time.isoformat(),
#         #     "timestamp": datetime.now().isoformat()
#         # }
#           prediction_json = {
#             "timestamp": now.isoformat(),
#             "predicted_time": anomaly_time.isoformat(),
#             "prediction": 1,
#             "message": f"Anomalie #{anomalie_count} détectée"
#         }

#          send_alert_kafka(json.dumps(prediction_json))


# if __name__ == "__main__":
#     main()

# hada lilfo9 khdam dakchi kima khso ikon ler alerte homa hadok 
#hada liltht kan khdam db ma3rft mal mo 
# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf
# from datetime import datetime, timedelta
# from alertes_producer import send_alert_kafka
# import asyncio
# import websockets
# from threading import Thread

# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("✅ Modèles chargés.")

# # Configuration des features
# lstm_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12'
# ]

# cnn_features = [
#     'sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#     'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#     'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#     'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#     'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#     'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#     'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#     'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#     'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#     'sensor_47', 'sensor_48', 'sensor_49', 'sensor_50_51'
# ]

# def preprocess_window(window, selected_features):
#     """Prétraite les données pour les modèles"""
#     if isinstance(window[0], list):
#         return np.array(window, dtype=np.float32)[:, :len(selected_features)]

#     data = []
#     for timestep in window:
#         row = [timestep.get(feat, 0) for feat in selected_features]
#         data.append(row)
#     return np.array(data, dtype=np.float32)

# def preprocess_for_lstm(window):
#     return preprocess_window(window, lstm_features)

# def preprocess_for_cnn(window):
#     return preprocess_window(window, cnn_features)

# async def send_alert_to_dashboard(alert_data):
#     """Envoi des alertes au dashboard via WebSocket"""
#     try:
#         async with websockets.connect("ws://localhost:8080/ws-alerts") as ws:
#             await ws.send(json.dumps(alert_data))
#     except Exception as e:
#         print(f"⚠️ Erreur WebSocket: {e}")

# def safe_send_alert(alert_data):
#     """Envoi sécurisé vers Kafka ET WebSocket"""
#     try:
#         # 1. Envoi Kafka (existant)
#         send_alert_kafka(alert_data['kafka_message'])
        
#         # 2. Envoi WebSocket (nouveau)
#         Thread(target=lambda: asyncio.run(
#             send_alert_to_dashboard(alert_data['ws_message'])
#         )).start()
        
#     except Exception as e:
#         print(f"🚨 Erreur d'envoi d'alerte: {e}")

# def main():
#     """Fonction principale de consommation Kafka"""
#     global anomalie_count
    
#     # Initialisation des variables
#     last_anomaly_time = None
#     anomaly_cooldown = 60  # 60s entre 2 alertes max
#     anomalie_count = 0
#     predicted_anomaly_times = []
#     time_window_minutes = 5
#     alerts_log_path = r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\alerts\alerts.log'
    
#     def already_alerted(anomaly_time):
#         """Vérifie si une anomalie similaire a déjà été alertée"""
#         for prev_time in predicted_anomaly_times:
#             diff = abs((anomaly_time - prev_time).total_seconds()) / 60.0
#             if diff <= time_window_minutes:
#                 return True
#         return False

#     # Configuration du consumer Kafka
#     consumer = KafkaConsumer(
#         'sensor-data',
#         bootstrap_servers=['127.0.0.1:9092'],
#         auto_offset_reset='earliest',
#         enable_auto_commit=True,
#         group_id='consumer-group-1',
#         value_deserializer=lambda x: json.loads(x.decode('utf-8'))
#     )

#     print("🎯 En attente de messages Kafka...")

#     for message in consumer:
#         try:
#             data = message.value
#             window = data['window']
#             now = datetime.now()

#             # Prétraitement des données
#             lstm_input = np.expand_dims(preprocess_for_lstm(window), axis=0)
#             cnn_input = np.expand_dims(preprocess_for_cnn(window), axis=0)

#             # Prédictions des modèles
#             lstm_pred_prob = lstm_model.predict(lstm_input)
#             cnn_pred_prob = cnn_model.predict(cnn_input)

#             # Combinaison des features
#             combined_features = np.hstack([
#                 lstm_pred_prob.flatten(),
#                 cnn_pred_prob.flatten()
#             ]).reshape(1, -1)

#             # Prédiction finale
#             final_pred = bagging_model.predict(combined_features)

#             if final_pred[0] == 1:
#                 print(f"{now} - ✅ État normal.")
#                 continue

#             anomaly_time = now + timedelta(minutes=11)

#             # Vérification des alertes récentes
#             if already_alerted(anomaly_time):
#                 print(f"{now} - 🔁 Anomalie déjà prévue autour de {anomaly_time}. Ignorée.")
#                 continue

#             # Traitement de la nouvelle anomalie
#             predicted_anomaly_times.append(anomaly_time)
#             anomalie_count += 1

#             # Formatage des messages
#             kafka_message = (
#                 f"{now.strftime('%Y-%m-%d %H:%M:%S')} - 🚨 Anomalie #{anomalie_count} détectée ! "
#                 f"Prévue pour : {anomaly_time.strftime('%Y-%m-%d %H:%M:%S')}"
#             )

#             ws_message = {
#                 "type": "alert",
#                 "id": anomalie_count,
#                 "window_index": data['window_index'],
#                 "predicted_time": anomaly_time.isoformat(),
#                 "timestamp": now.isoformat(),
#                 "sensor_values": window[0]  # Données brutes pour le dashboard
#             }

#             # Envoi double canal
#             safe_send_alert({
#                 'kafka_message': kafka_message,
#                 'ws_message': ws_message
#             })

#             # Log dans le fichier
#             with open(alerts_log_path, 'a', encoding='utf-8') as f:
#                 f.write(kafka_message + "\n")

#             # Nettoyage des anciennes prédictions
#             predicted_anomaly_times = [
#                 t for t in predicted_anomaly_times
#                 if t > now - timedelta(minutes=time_window_minutes)
#             ]

#         except Exception as e:
#             print(f"❌ Erreur lors du traitement: {e}")

# if __name__ == "__main__":
#     main()

# consumer.py
# consumer.py

# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf
# from datetime import datetime, timedelta
# from alertes_producer import send_alert_kafka

# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("✅ Modèles chargés.")

# # Config des features
# lstm_features = ['sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#                  'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#                  'sensor_10', 'sensor_11', 'sensor_12']

# cnn_features = ['sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#                 'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#                 'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#                 'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#                 'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#                 'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#                 'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#                 'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#                 'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#                 'sensor_47', 'sensor_48', 'sensor_49', 'sensor_50_51']

# def preprocess_window(window, selected_features):
#     return np.array(window, dtype=np.float32)[:, :len(selected_features)]

# def preprocess_for_lstm(window):
#     return preprocess_window(window, lstm_features)

# def preprocess_for_cnn(window):
#     return preprocess_window(window, cnn_features)

# def main():
#     consumer = KafkaConsumer(
#         'sensor-data',
#         bootstrap_servers=['127.0.0.1:9092'],
#         auto_offset_reset='earliest',
#         enable_auto_commit=True,
#         group_id='consumer-group-1',
#         value_deserializer=lambda x: json.loads(x.decode('utf-8'))
#     )

#     print("🎯 En attente de messages Kafka...")

#     for message in consumer:
#         try:
#             data = message.value
#             window = data['window']
#             now = datetime.now()

#             # Prétraitement
#             lstm_input = np.expand_dims(preprocess_for_lstm(window), axis=0)
#             cnn_input = np.expand_dims(preprocess_for_cnn(window), axis=0)

#             # Prédictions
#             lstm_pred = lstm_model.predict(lstm_input)
#             cnn_pred = cnn_model.predict(cnn_input)

#             combined_features = np.hstack([
#                 lstm_pred.flatten(),
#                 cnn_pred.flatten()
#             ]).reshape(1, -1)

#             final_pred = bagging_model.predict(combined_features)
#             prediction = int(final_pred[0])

#             # Préparation du message clair
#             if prediction == 0:
#                 anomaly_time = now + timedelta(minutes=11)
#                 message = f"🚨 Anomalie détectée après 11 minutes (à {anomaly_time.strftime('%H:%M')})"
#             else:
#                 message = "✅ État normal"

#             payload = {
#                 "timestamp": now.isoformat(),
#                 "predictedTime": (now + timedelta(minutes=11)).isoformat(),
#                 "prediction": prediction,
#                 "message": message
#             }

#             # Envoi à Kafka pour Spring
#             send_alert_kafka(json.dumps(payload))

#             print(f"📤 Payload envoyé : {payload}")

#         except Exception as e:
#             print(f"❌ Erreur : {e}")

# if __name__ == "__main__":
#     main()
import json
import numpy as np
from kafka import KafkaConsumer
import joblib
import tensorflow as tf
from datetime import datetime, timedelta
from alertes_producer import send_alert_kafka
import time

# Chargement des modèles
print("Chargement des modèles...")
lstm_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
cnn_model = tf.keras.models.load_model(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
bagging_model = joblib.load(r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
print("✅ Modèles chargés.")

# Features
lstm_features = ['sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
                 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
                 'sensor_10', 'sensor_11', 'sensor_12']

cnn_features = ['sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
                'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
                'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
                'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
                'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
                'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
                'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
                'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
                'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
                'sensor_47', 'sensor_48', 'sensor_49', 'sensor_50_51']

# Prétraitement
def preprocess_window(window, selected_features):
    return np.array(window, dtype=np.float32)[:, :len(selected_features)]

def preprocess_for_lstm(window):
    return preprocess_window(window, lstm_features)

def preprocess_for_cnn(window):
    return preprocess_window(window, cnn_features)

# Main
def main():
    consumer = KafkaConsumer(
        'sensor-data',
        bootstrap_servers=['127.0.0.1:9092'],
        auto_offset_reset='latest',
        enable_auto_commit=True,
        group_id='consumer-group-test',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )

    print("🎯 En attente de messages Kafka...")

    count = 0
    start_time = time.time()
    en_panne = False  # Pour éviter d’envoyer plusieurs alertes pour une même panne

    for message in consumer:
        try:
            data = message.value
            window = data['window']
            now = datetime.now()

            # Latence
            sent_timestamp = data.get('sent_timestamp')
            if sent_timestamp:
                latency_ms = (time.time() - sent_timestamp) * 1000
                print(f"⏱️ Latence Producer → Consumer : {latency_ms:.2f} ms")

            # Prétraitement
            lstm_input = np.expand_dims(preprocess_for_lstm(window), axis=0)
            cnn_input = np.expand_dims(preprocess_for_cnn(window), axis=0)

            # Prédictions
            lstm_pred = lstm_model.predict(lstm_input)
            cnn_pred = cnn_model.predict(cnn_input)
            combined_features = np.hstack([lstm_pred.flatten(), cnn_pred.flatten()]).reshape(1, -1)
            final_pred = bagging_model.predict(combined_features)
            prediction = int(final_pred[0])

            send_alert = False
            if prediction == 0:
                if not en_panne:
                    send_alert = True
                    en_panne = True
                    anomaly_time = now + timedelta(minutes=11)
                    message_text = f"🚨 Anomalie détectée après 11 minutes (à {anomaly_time.strftime('%H:%M')})"
                else:
                    print("⚠️ Panne toujours active, alerte ignorée.")
                    message_text = "⏳ Panne détectée mais déjà signalée"
            else:
                if en_panne:
                    print("✅ Retour à l'état normal détecté.")
                en_panne = False
                message_text = "✅ État normal"

            payload = {
                "timestamp": now.isoformat(),
                "predictedTime": (now + timedelta(minutes=11)).isoformat(),
                "prediction": prediction,
                "message": message_text
            }

            if send_alert or prediction == 1:
                send_alert_kafka(json.dumps(payload))
                print(f"📤 Payload envoyé : {payload}")
            else:
                print(f"📥 Payload NON envoyé (état déjà signalé)")

            # Débit
            count += 1
            if time.time() - start_time >= 1:
                print(f"📊 Débit Consumer : {count} msg/s")
                count = 0
                start_time = time.time()

        except Exception as e:
            print(f"❌ Erreur : {e}")

if __name__ == "__main__":
    main()





















































































#---------------------------------------------------------------------------







# import json
# import numpy as np
# from kafka import KafkaConsumer
# import joblib
# import tensorflow as tf
# from datetime import datetime, timedelta
# from alertes_producer import send_alert_kafka

# print("Chargement des modèles...")
# lstm_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\lstm_cluster_0.keras')
# cnn_model = tf.keras.models.load_model(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\model_cnn_v6_10_11_minmaxscaler.keras')
# bagging_model = joblib.load(
#     r'C:\Users\ikram\OneDrive\Documents\kafka-simulation\models\tree_classifier.pkl')
# print("✅ Modèles chargés.")

# # Config des features (inchangé)
# lstm_features = ['sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#                  'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#                  'sensor_10', 'sensor_11', 'sensor_12']

# cnn_features = ['sensor_00', 'sensor_01', 'sensor_02', 'sensor_03', 'sensor_04',
#                 'sensor_05', 'sensor_06', 'sensor_07', 'sensor_08', 'sensor_09',
#                 'sensor_10', 'sensor_11', 'sensor_12', 'sensor_13', 'sensor_14',
#                 'sensor_16', 'sensor_17', 'sensor_18', 'sensor_19', 'sensor_20',
#                 'sensor_21', 'sensor_22', 'sensor_23', 'sensor_24', 'sensor_25',
#                 'sensor_26', 'sensor_27', 'sensor_28', 'sensor_29', 'sensor_30',
#                 'sensor_31', 'sensor_32', 'sensor_33', 'sensor_34', 'sensor_35',
#                 'sensor_36', 'sensor_38', 'sensor_39', 'sensor_40', 'sensor_41',
#                 'sensor_42', 'sensor_43', 'sensor_44', 'sensor_45', 'sensor_46',
#                 'sensor_47', 'sensor_48', 'sensor_49', 'sensor_50_51']

# # État précédent (None au début)
# previous_state = None  

# def preprocess_window(window, selected_features):
#     return np.array(window, dtype=np.float32)[:, :len(selected_features)]

# def preprocess_for_lstm(window):
#     return preprocess_window(window, lstm_features)

# def preprocess_for_cnn(window):
#     return preprocess_window(window, cnn_features)

# def main():
#     global previous_state
    
#     consumer = KafkaConsumer(
#         'sensor-data',
#         bootstrap_servers=['127.0.0.1:9092'],
#         auto_offset_reset='earliest',
#         enable_auto_commit=True,
#         group_id='consumer-group-1',
#         value_deserializer=lambda x: json.loads(x.decode('utf-8')))
    
#     print("🎯 En attente de messages Kafka...")

#     for message in consumer:
#         try:
#             data = message.value
#             window = data['window']
#             now = datetime.now()

#             # Prétraitement (inchangé)
#             lstm_input = np.expand_dims(preprocess_for_lstm(window), axis=0)
#             cnn_input = np.expand_dims(preprocess_for_cnn(window), axis=0)

#             # Prédictions (inchangé)
#             lstm_pred = lstm_model.predict(lstm_input)
#             cnn_pred = cnn_model.predict(cnn_input)

#             combined_features = np.hstack([
#                 lstm_pred.flatten(),
#                 cnn_pred.flatten()
#             ]).reshape(1, -1)

#             final_pred = bagging_model.predict(combined_features)
#             current_state = int(final_pred[0])  # 0 = anomalie, 1 = normal

#             # Logique d'alerte simplifiée
#             if previous_state is None:
#                 # Premier état détecté - toujours alerter
#                 send_alert = True
#             elif previous_state == 1 and current_state == 0:
#                 # Changement normal → anomalie
#                 send_alert = True
#             elif previous_state == 0 and current_state == 1:
#                 # Changement anomalie → normal
#                 send_alert = True
#             else:
#                 # Même état que précédemment - pas d'alerte
#                 send_alert = False

#             if send_alert:
#                 if current_state == 0:
#                     anomaly_time = now + timedelta(minutes=11)
#                     message = f"🚨 [NOUVELLE ANOMALIE] Détectée - prévue à {anomaly_time.strftime('%H:%M')}"
#                 else:
#                     message = "✅ [RETOUR À LA NORMAL] La machine fonctionne normalement"
                
#                 payload = {
#                     "timestamp": now.isoformat(),
#                     "predictedTime": (now + timedelta(minutes=11)).isoformat() if current_state == 0 else None,
#                     "prediction": current_state,
#                     "message": message
#                 }

#                 send_alert_kafka(json.dumps(payload))
#                 print(f"📤 Alerte envoyée : {message}")

#             # Mettre à jour l'état précédent
#             previous_state = current_state

#         except Exception as e:
#             print(f"❌ Erreur : {e}")

# if __name__ == "__main__":
#     main()