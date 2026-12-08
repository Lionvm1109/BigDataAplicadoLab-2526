import json
from kafka import KafkaConsumer
from pymongo import MongoClient

cliente_mongo = MongoClient('mongodb://localhost:27017/')
coleccion = cliente_mongo['iot_db']['alertas_temperatura']

consumer = KafkaConsumer(
    'alertas-criticas',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("💾 Guardando alertas críticas en MongoDB...")
try:
    for mensaje in consumer:
        alerta = mensaje.value
        coleccion.insert_one(alerta)
        print(f"Insertado en alertas_temperatura: {alerta}")
except KeyboardInterrupt:
    print("\nDeteniendo consumidor...")
finally:
    consumer.close()
    cliente_mongo.close()