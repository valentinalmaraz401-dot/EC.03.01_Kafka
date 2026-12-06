import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

# 1. Conectamos con Kafka y convertimos los datos a texto JSON
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

sensores = ["S-01", "S-02", "S-03", "S-04"]
topic_salida = "telemetria-bruta"

print("🌡️ Productor de telemetría bruta iniciado... (Ctrl+C para detener)")

try:
    while True:
        # 2. Creamos una lectura con temperatura entre 18.0 y 42.0 °C (algunas pasarán de 30 °C)
        dato = {
            "sensor_id": random.choice(sensores),
            "temperatura": round(random.uniform(18.0, 42.0), 1),
            "timestamp": datetime.now().isoformat(timespec="seconds")
        }

        # 3. Enviamos el dato sin filtrar al primer topic: 'telemetria-bruta'
        producer.send(topic_salida, value=dato)
        producer.flush()
        print(f"📤 [telemetria-bruta] Enviado -> {dato}")

        time.sleep(1.5)

except KeyboardInterrupt:
    print("\n🛑 Productor detenido.")
finally:
    producer.close()
