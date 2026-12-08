from datetime import datetime
import json
from kafka import KafkaConsumer
from pymongo import MongoClient

# Conexión a MongoDB
cliente_mongo = MongoClient('mongodb://localhost:27017/')
db = cliente_mongo['iot_db']
coleccion = db['telemetria_enriquecida']

# Diccionario de metadatos de los sensores
sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"}
}

consumer = KafkaConsumer(
    'telemetria-iot',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("📥 Esperando mensajes para enriquecer y guardar en MongoDB...")
for mensaje in consumer:
    dato = mensaje.value
    sensor_id = dato["sensor_id"]
    info = sensores_info.get(sensor_id, {"ubicacion": "Desconocida", "responsable": "N/A"})
    
    documento_enriquecido = {
        "sensor_id": sensor_id,
        "temperatura": dato["temperatura"],
        "ubicacion": info["ubicacion"],
        "responsable": info["responsable"],
        "timestamp": datetime.now().isoformat(timespec='seconds')
    }
    
    coleccion.insert_one(documento_enriquecido)
    print(f"Guardado en MongoDB: {documento_enriquecido}")