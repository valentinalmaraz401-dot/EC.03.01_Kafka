import json
from datetime import datetime
from kafka import KafkaConsumer
from pymongo import MongoClient

# 1. Nos conectamos a MongoDB y seleccionamos la base de datos y colección
cliente_mongo = MongoClient("mongodb://localhost:27017/")
db = cliente_mongo["invernadero_db"]
coleccion = db["telemetria_enriquecida"]

# 2. Tabla de metadatos (información fija de cada sensor para enriquecer el dato)
sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur",   "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas",  "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena","responsable": "Marc"}
}

# 3. Conectamos el consumidor de Kafka al topic 'telemetria-iot'
consumer = KafkaConsumer(
    "telemetria-iot",
    bootstrap_servers=['localhost:9092'],
    group_id="grupo-enriquecimiento-iot",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("Consumidor IoT escuchando y guardando en MongoDB... (Ctrl+C para detener)")

try:
    for mensaje in consumer:
        dato_crudo = mensaje.value
        sensor_id = dato_crudo["sensor_id"]

        # 4. Buscamos la ubicación y responsable de ese sensor en nuestro diccionario
        info_extra = sensores_info.get(sensor_id, {"ubicacion": "Desconocida", "responsable": "N/A"})

        # 5. Armamos el documento completo (dato original + ubicación + responsable + hora actual)
        documento_final = {
            "sensor_id": sensor_id,
            "temperatura": dato_crudo["temperatura"],
            "ubicacion": info_extra["ubicacion"],
            "responsable": info_extra["responsable"],
            "timestamp": datetime.now().isoformat(timespec="seconds")
        }

        # 6. Guardamos el documento enriquecido en MongoDB
        coleccion.insert_one(documento_final)

        # Quitamos el _id interno solo para imprimir limpio en consola
        documento_final.pop("_id", None)
        print(f"Guardado en MongoDB -> {documento_final}")

except KeyboardInterrupt:
    print("\nConsumidor IoT detenido.")
finally:
    consumer.close()
    cliente_mongo.close()
