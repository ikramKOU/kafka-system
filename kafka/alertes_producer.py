# # # alertes_producer.py

# # from confluent_kafka import Producer
# # import time
# # import socket

# # conf = {
# #     'bootstrap.servers': 'localhost:9092',
# #     'client.id': socket.gethostname(),
# # }
# # producer = Producer(conf)

# # TOPIC_ALERTES = 'alertes-data'

# # def delivery_report(err, msg):
# #     if err:
# #         print(f"❌ Erreur envoi alerte : {err}")
# #     else:
# #         print(f"✅ Alerte envoyée sur Kafka : {msg.topic()} [{msg.partition()}]")

# # def send_alert_kafka(message_alert):
# #     try:
# #         producer.produce(
# #             TOPIC_ALERTES,
# #             key=str(time.time_ns()),
# #             value=message_alert.encode('utf-8'),
# #             callback=delivery_report
# #         )
# #         producer.flush()
# #     except Exception as e:
# #         print(f"❌ Erreur lors de l'envoi Kafka : {e}")
# from confluent_kafka import Producer
# import time
# import socket

# conf = {
#     'bootstrap.servers': 'localhost:9092',
#     'client.id': socket.gethostname(),
# }
# producer = Producer(conf)

# TOPIC_ALERTES = 'alertes-data'

# def delivery_report(err, msg):
#     if err:
#         print(f"❌ Erreur Kafka : {err}")
#     else:
#         print(f"✅ Alerte envoyée : {msg.topic()} [{msg.partition()}]")

# def send_alert_kafka(message_json):
#     try:
#         producer.produce(
#             TOPIC_ALERTES,
#             key=str(time.time_ns()),
#             value=message_json.encode('utf-8'),
#             callback=delivery_report
#         )
#         producer.flush()
#     except Exception as e:
#         print(f"❌ Erreur envoi Kafka : {e}")

#alertes_producer.py
from confluent_kafka import Producer
import time
import socket

conf = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': socket.gethostname(),
}
producer = Producer(conf)

TOPIC_ALERTES = 'alertes-data'

def delivery_report(err, msg):
    if err:
        print(f"❌ Erreur Kafka : {err}")
    else:
        print(f"✅ Alerte envoyée : {msg.topic()} [{msg.partition()}]")

def send_alert_kafka(message_json):
    try:
        producer.produce(
            TOPIC_ALERTES,
            key=str(time.time_ns()),
            value=message_json.encode('utf-8'),
            callback=delivery_report
        )
        producer.flush()
    except Exception as e:
        print(f"❌ Erreur envoi Kafka : {e}")
