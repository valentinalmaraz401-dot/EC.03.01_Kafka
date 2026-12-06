import json
import random
import time
from kafka import KafkaProducer

# 1. Conectamos con el servidor de Kafka en local y convertimos los datos a texto JSON
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# 2. Lista de los 4 sensores disponibles en el invernadero
sensores = ["S-01", "S-02", "S-03", "S-04"]
topic = "telemetria-iot"

print("Sensor IoT encendido. Enviando lecturas cada 2 segundos... (Ctrl+C para detener)")

try:
    while True:
        # 3. Elegimos un sensor al azar y generamos una temperatura entre 15.0 y 38.0 °C
        mensaje = {
            "sensor_id": random.choice(sensores),
            "temperatura": round(random.uniform(15.0, 38.0), 1)
        }

        # 4. Mandamos el dato crudo al topic 'telemetria-iot'
        producer.send(topic, value=mensaje)
        producer.flush()
        print(f"Enviado -> {mensaje}")

        # 5. Esperamos 2 segundos antes de la siguiente lectura
        time.sleep(2)

except KeyboardInterrupt:
    print("\nProductor IoT detenido.")
finally:
    producer.close()
