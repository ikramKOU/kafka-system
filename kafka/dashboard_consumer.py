# dashboard_consumer.py

from kafka import KafkaConsumer
import json
import websockets
import asyncio
from datetime import datetime
import time  # ✅ Import manquant

# Fonction pour envoyer des données via WebSocket à Spring Boot
async def send_to_websocket(data):
    uri = "ws://localhost:8080/ws-raw"  # 🔁 Adaptable selon ton backend
    try:
        async with websockets.connect(uri) as ws:
            await ws.send(json.dumps(data))
    except Exception as e:
        print(f"⚠️ Erreur WebSocket: {e}")

# Fonction principale pour consommer depuis Kafka et transférer au dashboard
def main():
    consumer = KafkaConsumer(
        'sensor-data',
        bootstrap_servers=['127.0.0.1:9092'],
        auto_offset_reset='earliest',
        enable_auto_commit=True,

        group_id='dashboard-group',
        value_deserializer=lambda x: x.decode('utf-8')
    )

    print("📊 [Dashboard Consumer] Prêt à recevoir des données...")

    for message in consumer:
        
        print(f"Offset: {message.offset}, Key: {message.key}, Value: {message.value}")
        try:
            raw_data = message.value

            # Format simple pour le front (peut être adapté)
            simplified = {
                'timestamp': datetime.now().isoformat(),
                'window_index': raw_data['window_index'],
                # 'sensor_values': raw_data['window'][0],  # ✅ Premier snapshot
                'sensor_values': raw_data['window'][0][1:],
                'is_anomaly': False  # À remplir si nécessaire
            }

            # Envoi vers WebSocket (Spring)
            asyncio.get_event_loop().run_until_complete(
                send_to_websocket(simplified)
            )

            print(f"📩 Données envoyées au dashboard (fenêtre {raw_data['window_index']})")

        except Exception as e:
            print(f"❌ Erreur lors du traitement du message : {str(e)}")

# Boucle principale avec reconnexion automatique
if __name__ == "__main__":
    while True:
        try:
            main()
        except KeyboardInterrupt:
            print("🛑 Consumer arrêté par l'utilisateur.")
            break
        except Exception as e:
            print(f"🔌 Reconnexion dans 5 secondes... (Erreur: {e})")
            time.sleep(5)
