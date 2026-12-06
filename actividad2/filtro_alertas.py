import json
from kafka import KafkaConsumer, KafkaProducer

# 1. Consumidor que lee todas las lecturas desde el primer topic ('telemetria-bruta')
consumer = KafkaConsumer(
    "telemetria-bruta",
    bootstrap_servers=['localhost:9092'],
    group_id="grupo-filtro-alertas",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

# 2. Productor que reenviará solo las alertas al segundo topic ('alertas-criticas')
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("🔍 Filtro activo: vigilando temperaturas mayores a 30 °C... (Ctrl+C para detener)")

try:
    for mensaje in consumer:
        lectura = mensaje.value
        temp = lectura["temperatura"]

        # 3. Verificamos la regla de negocio: ¿la temperatura supera los 30.0 °C?
        if temp > 30.0:
            # 4. Agregamos la etiqueta de alerta y mandamos al topic 'alertas-criticas'
            lectura["alerta"] = "TEMPERATURA CRITICA"
            producer.send("alertas-criticas", value=lectura)
            producer.flush()
            print(f"🚨 ALERTA enviada a 'alertas-criticas' -> {lectura}")
        else:
            # 5. Si es 30.0 °C o menor, la descartamos y no pasa al segundo topic
            print(f"❄️ Normal ({temp} °C) -> Ignorada")

except KeyboardInterrupt:
    print("\n🛑 Filtro de alertas detenido.")
finally:
    consumer.close()
    producer.close()
