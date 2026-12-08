import json
from kafka import KafkaConsumer, KafkaProducer

consumer = KafkaConsumer(
    'telemetria-bruta',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("🔍 Filtro activo: vigilando temperaturas > 30°C...")
try:
    for mensaje in consumer:
        dato = mensaje.value
        if dato["temperatura"] > 30.0:
            producer.send('alertas-criticas', value=dato)
            print(f"🚨 ALERTA REENVIADA: {dato}")
        else:
            print(f"Normal (descartado): {dato['temperatura']}°C")
except KeyboardInterrupt:
    print("\nDeteniendo filtro...")
finally:
    consumer.close()
    producer.close()