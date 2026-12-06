from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# 1. Iniciamos Spark descargando automáticamente el conector oficial para Kafka
spark = (
    SparkSession.builder
    .appName("KafkaSparkConteo")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
    .getOrCreate()
)
# Reducimos los logs técnicos de Spark para ver limpia la tabla en consola
spark.sparkContext.setLogLevel("WARN")

# 2. Definimos la estructura exacta del JSON que manda nuestro productor IoT
esquema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("temperatura", DoubleType(), True)
])

# 3. Nos conectamos al stream de Kafka escuchando los mensajes nuevos del topic 'telemetria-iot'
flujo_kafka = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "telemetria-iot")
    .option("startingOffsets", "latest")
    .load()
)

# 4. Convertimos los bytes de Kafka a texto y extraemos 'sensor_id' y 'temperatura'
lecturas = (
    flujo_kafka
    .select(from_json(col("value").cast("string"), esquema).alias("datos"))
    .select("datos.*")
)

# 5. Agrupamos por sensor_id y contamos cuántos mensajes ha enviado cada uno
conteo_sensores = lecturas.groupBy("sensor_id").count().orderBy("sensor_id")

# 6. Imprimimos la tabla completa actualizada cada 5 segundos
consulta = (
    conteo_sensores.writeStream
    .outputMode("complete")
    .format("console")
    .trigger(processingTime="5 seconds")
    .start()
)

print("📊 Spark Streaming (Conteo por sensor) activo... Esperando lecturas de Kafka...")
consulta.awaitTermination()
