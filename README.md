# Práctica Integral: Streaming de Datos en Tiempo Real con Apache Kafka, MongoDB y Apache Spark

* **Alumno:** Valentín Almaraz
* **Repositorio:** [https://github.com/valentinalmaraz401-dot/EC.03.01_Kafka](https://github.com/valentinalmaraz401-dot/EC.03.01_Kafka.git)
* **Asignatura:** Manejo Masivo de Datos (`EC.03.01_Kafka` / `ED.03.05.-Kafka`)
* **Tecnologías:** Apache Kafka (KRaft Mode), MongoDB 7, Apache Spark Structured Streaming (PySpark 3.5.3), Python 3 y Docker Compose.

---

## 1. Fundamentos Teóricos: ¿Qué es Apache Kafka y cómo funciona?

**Apache Kafka** es una plataforma distribuida de transmisión de eventos (*event streaming*) de código abierto diseñada para ingerir, almacenar, procesar y distribuir flujos masivos de datos en tiempo real con altísimo rendimiento y baja latencia.

### Conceptos Clave de la Arquitectura
* **Evento / Mensaje:** Unidad mínima de información que registra algo que ocurrió (por ejemplo, la lectura de temperatura de un sensor IoT en formato JSON).
* **Producer (Productor):** Aplicación cliente que publica (escribe) eventos hacia Kafka sin preocuparse por quién ni cuándo los va a leer.
* **Topic (Tópico):** Canal o categoría lógica donde se almacenan los mensajes ordenados cronológicamente (funciona como un registro inmutable de *append-only log*). En esta práctica utilizamos tres topics: `telemetria-iot`, `telemetria-bruta` y `alertas-criticas`.
* **Partitions (Particiones):** Subdivisiones internas de un topic que permiten escalar horizontalmente y leer en paralelo.
* **Consumer (Consumidor):** Aplicación cliente que se suscribe a uno o varios topics para leer y procesar los eventos a su propio ritmo.
* **Consumer Group (Grupo de Consumidores):** Conjunto de consumidores que cooperan para repartirse la lectura de un topic y mantener el control de qué mensajes ya fueron leídos (*offsets*).
* **Broker:** Servidor de Kafka que almacena las particiones en disco y atiende las peticiones de productores y consumidores.
* **Modo KRaft (Kafka Raft):** Arquitectura moderna de Kafka que elimina la dependencia externa de Apache ZooKeeper, gestionando los metadatos del clúster directamente dentro de los propios brokers mediante consenso Raft.

---

## 2. Estructura del Proyecto

El repositorio está organizado de manera modular separando la infraestructura, cada actividad práctica y las evidencias visuales de ejecución:

```text
EC.03.01_Kafka/
├── docker-compose.yml                  # Definición de contenedores: Kafka (KRaft) y MongoDB 7
├── .gitignore                          # Exclusión de entorno virtual (venv/) y caché de Python
├── README.md                           # Documentación completa del proyecto
├── actividad1/                         # Enriquecimiento de datos IoT en vuelo
│   ├── productor_iot.py                # Simula 4 sensores enviando lecturas crudas
│   └── consumidor_iot.py               # Enriquece con metadatos y guarda en MongoDB
├── actividad2/                         # Pipeline multi-topic y filtrado de alertas críticas
│   ├── productor_sensor.py             # Genera lecturas brutas hacia 'telemetria-bruta'
│   ├── filtro_alertas.py               # Filtra temperatura > 30 °C hacia 'alertas-criticas'
│   └── consumidor_mongodb.py           # Persiste únicamente alertas críticas en MongoDB
├── actividad3/                         # Procesamiento analítico con Spark Structured Streaming
│   ├── spark_conteo.py                 # Conteo en tiempo real por sensor cada 5 segundos
│   └── spark_ventana.py                # Media móvil con ventanas deslizantes de 30s cada 10s
└── capturas/                           # Evidencias gráficas de infraestructura, ejecución y BD
    ├── 0_docker_topics.png
    ├── 01a_ejecucion_actividad1.png
    ├── 01b_mongodb_actividad1.png
    ├── 01b_mongodb_actividad1_2.png
    ├── 01b_mongodb_actividad1_3.png
    ├── 01b_mongodb_actividad1_4.png
    ├── 02a_ejecucion_actividad2.png
    ├── 02b_mongodb_actividad2.png
    ├── 03a_spark_conteo.png
    └── 03b_spark_ventana.png
```

---

## 3. Despliegue de Infraestructura (Docker + Kafka KRaft + MongoDB)

Para garantizar reproducibilidad total sin conflictos de dependencias en el sistema operativo anfitrión (Ubuntu Linux), se levantaron dos contenedores aislados mediante `docker-compose.yml`:

1. **`kafka-broker-1` (`confluentinc/cp-kafka:latest`):** Configurado en modo KRaft (`KAFKA_PROCESS_ROLES: "broker,controller"`) exponiendo el puerto `9092` para clientes locales.
2. **`mongodb-kafka` (`mongo:7`):** Base de datos orientada a documentos exponiendo el puerto `27017` para persistir los resultados procesados en la base de datos `invernadero_db`.

### Comandos de Inicialización
```bash
# 1. Levantar los contenedores en segundo plano
docker compose up -d

# 2. Crear los tres topics requeridos en el broker
docker exec kafka-broker-1 kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic telemetria-iot --partitions 1 --replication-factor 1
docker exec kafka-broker-1 kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic telemetria-bruta --partitions 1 --replication-factor 1
docker exec kafka-broker-1 kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic alertas-criticas --partitions 1 --replication-factor 1

# 3. Verificar contenedores activos y listado de topics
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
docker exec kafka-broker-1 kafka-topics --bootstrap-server localhost:9092 --list
```

### Entorno Virtual de Python
```bash
python3 -m venv venv
source venv/bin/activate
pip install kafka-python-ng pymongo pyspark==3.5.3
```

---

## 4. Desarrollo Detallado de las Actividades

### Actividad 1: Enriquecimiento de Datos IoT en Vuelo
* **Objetivo:** Optimizar el ancho de banda de los dispositivos IoT transmitiendo únicamente los datos esenciales (`sensor_id` y `temperatura`) al topic `telemetria-iot`, delegando al consumidor la tarea de cruzar cada lectura con un catálogo de metadatos (`ubicacion` y `responsable`), estampar la marca de tiempo (`timestamp`) y almacenarla en MongoDB.
* **Flujo de datos:**
  `productor_iot.py` $\rightarrow$ Topic `telemetria-iot` $\rightarrow$ `consumidor_iot.py` $\rightarrow$ MongoDB (`invernadero_db.telemetria_enriquecida`).
* **Catálogo de enriquecimiento aplicado:**
  * `S-01`: Invernadero Norte (Responsable: Ana)
  * `S-02`: Invernadero Sur (Responsable: Pedro)
  * `S-03`: Almacén Semillas (Responsable: Laura)
  * `S-04`: Zona de Cuarentena (Responsable: Marc)
* **Ejecución:**
  ```bash
  # Terminal 1
  python actividad1/consumidor_iot.py
  # Terminal 2
  python actividad1/productor_iot.py
  ```
* **Verificación en MongoDB:**
  ```bash
  docker exec -it mongodb-kafka mongosh --quiet --eval 'db.getSiblingDB("invernadero_db").telemetria_enriquecida.find({}, {_id: 0}).limit(12).toArray()'
  ```

---

### Actividad 2: Pipeline Multi-Topic y Filtrado de Alertas Críticas
* **Objetivo:** Implementar una arquitectura de procesamiento de eventos encadenada con **dos topics independientes**, desacoplando la ingesta masiva de datos brutos de la detección y almacenamiento de anomalías térmicas.
* **Flujo de datos:**
  `productor_sensor.py` $\rightarrow$ Topic `telemetria-bruta` $\rightarrow$ `filtro_alertas.py` (Regla: $\text{temperatura} > 30.0\text{ }^\circ\text{C}$) $\rightarrow$ Topic `alertas-criticas` $\rightarrow$ `consumidor_mongodb.py` $\rightarrow$ MongoDB (`invernadero_db.alertas_temperatura`).
* **Lógica de los componentes:**
  1. **`productor_sensor.py`:** Publica cada 1.5 segundos lecturas aleatorias entre $18.0\text{ }^\circ\text{C}$ y $42.0\text{ }^\circ\text{C}$ con `timestamp` en el topic `telemetria-bruta`.
  2. **`filtro_alertas.py`:** Actúa simultáneamente como consumidor y productor. Evalúa cada evento entrante; si $\text{temperatura} \le 30.0\text{ }^\circ\text{C}$ lo descarta, pero si $\text{temperatura} > 30.0\text{ }^\circ\text{C}$ añade el campo `"alerta": "TEMPERATURA CRITICA"` y lo reenvía al topic `alertas-criticas`.
  3. **`consumidor_mongodb.py`:** Escucha exclusivamente `alertas-criticas`, garantizando que en la colección `alertas_temperatura` solo persistan incidentes reales.
* **Ejecución:**
  ```bash
  # Terminal 1
  python actividad2/consumidor_mongodb.py
  # Terminal 2
  python actividad2/filtro_alertas.py
  # Terminal 3
  python actividad2/productor_sensor.py
  ```
* **Verificación en MongoDB:**
  ```bash
  docker exec -it mongodb-kafka mongosh --quiet --eval 'db.getSiblingDB("invernadero_db").alertas_temperatura.find({}, {_id: 0}).limit(10).forEach(d => print(JSON.stringify(d)))'
  ```

---

### Actividad 3: Analítica en Tiempo Real con Apache Spark Structured Streaming
* **Objetivo:** Conectar el motor distribuido **Apache Spark** directamente al stream de Kafka (`telemetria-iot`) mediante el conector `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` para ejecutar agregaciones continuas sobre flujos infinitos de datos.

#### Parte A: Conteo Acumulado por Sensor (`actividad3/spark_conteo.py`)
* Deserializa el payload JSON de Kafka mediante `from_json` y un esquema `StructType` explícito.
* Agrupa los eventos por `sensor_id` y calcula el total acumulado (`count()`).
* Imprime la tabla completa en consola cada **5 segundos** (`trigger(processingTime="5 seconds")`, `outputMode("complete")`).

#### Parte B: Temperatura Media en Ventanas Deslizantes (`actividad3/spark_ventana.py`)
* Utiliza la marca de tiempo nativa del mensaje en Kafka (`timestamp`) aplicando tolerancia a datos tardíos con `withWatermark("timestamp", "30 seconds")`.
* Agrupa las lecturas en **ventanas deslizantes (*sliding windows*) de 30 segundos de duración que avanzan cada 10 segundos** (`window(col("timestamp"), "30 seconds", "10 seconds")`).
* Calcula el promedio de temperatura redondeado a dos decimales (`temp_media`) y actualiza en consola las ventanas modificadas cada **10 segundos** (`outputMode("update")`).

* **Ejecución:**
  ```bash
  # Terminal 1 (Productor de datos)
  python actividad1/productor_iot.py

  # Terminal 2 (Ejecutar Parte A o Parte B)
  python actividad3/spark_conteo.py
  python actividad3/spark_ventana.py
  ```

---

## 5. Evidencias de Ejecución (Capturas)

Todas las capturas de respaldo se encuentran alojadas en la carpeta `capturas/`:

| Evidencia | Archivo | Descripción |
| :--- | :--- | :--- |
| **Infraestructura** | `capturas/0_docker_topics.png` | Contenedores `kafka-broker-1` y `mongodb-kafka` activos y verificación de los 3 topics creados. |
| **Actividad 1 (Flujo)** | `capturas/01a_ejecucion_actividad1.png` | Ejecución simultánea de `productor_iot.py` y `consumidor_iot.py` enriqueciendo registros en vivo. |
| **Actividad 1 (BD)** | `capturas/01b_mongodb_actividad1.png` *(y partes 2–4)* | Consulta en `mongosh` mostrando más de 10 documentos en `telemetria_enriquecida` con ubicación, responsable y timestamp. |
| **Actividad 2 (Pipeline)** | `capturas/02a_ejecucion_actividad2.png` | Ejecución coordinada de productor, filtro de alertas ($> 30\text{ }^\circ\text{C}$) y consumidor MongoDB. |
| **Actividad 2 (BD)** | `capturas/02b_mongodb_actividad2.png` | Consulta en `mongosh` comprobando que `alertas_temperatura` almacena únicamente registros superiores a $30\text{ }^\circ\text{C}$. |
| **Actividad 3A (Spark)** | `capturas/03a_spark_conteo.png` | Tabla de Spark Structured Streaming mostrando el conteo acumulado por `sensor_id` actualizado cada 5 segundos. |
| **Actividad 3B (Spark)** | `capturas/03b_spark_ventana.png` | Tabla de Spark Structured Streaming calculando `temp_media` en ventanas deslizantes de 30s cada 10s. |

---

## 6. Conclusiones
Mediante esta práctica se comprobó la capacidad de **Apache Kafka** para actuar como columna vertebral de arquitecturas orientadas a eventos: permite desacoplar productores ligeros de consumidores especializados, enrutar flujos mediante múltiples topics según reglas de negocio en tiempo real, persistir resultados estructurados en **MongoDB** y realizar cálculos temporales complejos mediante **Spark Structured Streaming**.