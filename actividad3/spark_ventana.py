from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, avg, round as spark_round
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# 1. Iniciamos Spark con el conector para Kafka
spark = (
    SparkSession.builder
    .appName("KafkaSparkVentana")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# 2. Esquema del JSON que entra desde Kafka
esquema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("temperatura", DoubleType(), True)
])

# 3. Leemos el flujo de datos desde el topic 'telemetria-iot' junto con su hora en Kafka (timestamp)
flujo_kafka = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "telemetria-iot")
    .option("startingOffsets", "latest")
    .load()
)

# 4. Extraemos los campos del JSON y conservamos la marca de tiempo del evento
lecturas = (
    flujo_kafka
    .select(
        from_json(col("value").cast("string"), esquema).alias("datos"),
        col("timestamp")
    )
    .select("datos.sensor_id", "datos.temperatura", "timestamp")
)

# 5. Aplicamos watermark de 30s y ventana deslizante de 30s que avanza cada 10s
media_ventana = (
    lecturas
    .withWatermark("timestamp", "30 seconds")
    .groupBy(
        window(col("timestamp"), "30 seconds", "10 seconds"),
        col("sensor_id")
    )
    .agg(spark_round(avg("temperatura"), 2).alias("temp_media"))
    .select(
        col("window.start").alias("inicio_ventana"),
        col("window.end").alias("fin_ventana"),
        col("sensor_id"),
        col("temp_media")
    )
)

# 6. Mostramos en consola las ventanas actualizadas en modo 'update' cada 10 segundos
consulta = (
    media_ventana.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .trigger(processingTime="10 seconds")
    .start()
)

print("📈 Spark Streaming (Ventanas de 30s cada 10s) activo... Esperando lecturas...")
consulta.awaitTermination()
