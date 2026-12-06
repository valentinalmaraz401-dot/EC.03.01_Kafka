import json
from kafka import KafkaConsumer
from pymongo import MongoClient

# 1. Conectamos a MongoDB (base 'invernadero_db', colección 'alertas_temperatura')
cliente_mongo = MongoClient("mongodb://localhost:27017/")
db = cliente_mongo["invernadero_db"]
coleccion = db["alertas_temperatura"]

# 2. Consumidor que escucha ÚNICAMENTE el topic de alertas críticas
consumer = KafkaConsumer(
    "alertas-criticas",
    bootstrap_servers=['localhost:9092'],
    group_id="grupo-guardado-alertas",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("💾 Consumidor de alertas escuchando 'alertas-criticas'... (Ctrl+C para detener)")

try:
    for mensaje in consumer:
        alerta = mensaje.value

        # 3. Guardamos en MongoDB solo los registros críticos que llegaron a este topic
        coleccion.insert_one(alerta)

        alerta.pop("_id", None)
        print(f"✅ Alerta guardada en MongoDB -> {alerta}")

except KeyboardInterrupt:
    print("\n🛑 Consumidor de alertas detenido.")
finally:
    consumer.close()
    cliente_mongo.close()
