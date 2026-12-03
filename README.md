# Modernización de Plataforma Logística Farmacéutica con Apache Spark, Kafka y HDFS

Proyecto de ingeniería de datos orientado a la supervisión integral de la cadena de frío en el transporte farmacéutico. Implementa una arquitectura unificada **Batch + Streaming** bajo el patrón **Medallion** sobre un clúster contenedorizado (Apache Hadoop HDFS 3.4, Apache Kafka 4.0 y Apache Spark 3.5), permitiendo tanto el procesamiento histórico consolidado como la detección en tiempo real de rupturas térmicas ($> 8.0^\circ\text{C}$).

---

## 1. Estructura del Repositorio

```text
5075-lab-spark-sql-alvarezmanuel/
├── README.md                        # Documentación técnica, despliegue y guía de ejecución
├── data/
│   └── telemetria_envios.csv        # Dataset origen de telemetría logística
├── docs/
│   ├── informe_laboratorio.pdf      # Memoria técnica completa del laboratorio
│   └── evidencias/                  # Capturas de pantalla verificadas (E1 - E5)
│       ├── EvidenciaE1.png          # Inicialización de infraestructura y directorios HDFS
│       ├── EvidenciaE2.png          # Ejecución del pipeline Batch (capa Curated en Parquet)
│       ├── EvidenciaE3.png          # Ingesta en tiempo real desde Apache Kafka
│       ├── EvidenciaE4.png          # Alertas térmicas persistidas en HDFS y Spark SQL
│       ├── EvidenciaE5_1.png        # Auditoría Spark Web UI: Vista general de Spark Jobs
│       └── EvidenciaE5_2.png        # Auditoría Spark Web UI: DAG Visualization y Shuffle
└── src/
    ├── etl_batch_medallion.py       # Fase 1: Ingesta Batch Raw -> Curated (Parquet/Snappy)
    └── streaming_alertas_sql.py     # Fase 2: Structured Streaming Kafka -> Spark SQL -> HDFS
```

> **Nota sobre las evidencias de auditoría (Fase 3):** La **Evidencia E5** se encuentra dividida en dos capturas complementarias dentro de `docs/evidencias/` para mejor entendimiento:
> * **`EvidenciaE5_1`**: Panel principal de **Spark Jobs** (`http://localhost:4040/jobs/`), mostrando el historial de ejecución, el modo de planificación `FIFO`, los trabajos completados y las etapas optimizadas (*skipped*).
> * **`EvidenciaE5_2`**: Vista detallada del **DAG Visualization** y las etapas (*Stages*), ilustrando la operación `Exchange` disparada por el *Shuffle*, la lectura adaptativa (`AQEShuffleRead`) y la generación de código nativo (`WholeStageCodegen`).

---

## 2. Arquitectura y Flujo de Datos

1. **Capa Bronze (`/datos/raw`):** Almacenamiento distribuido en HDFS del fichero CSV bruto (`telemetria_envios.csv`) conservando los datos originales sin alterar.
2. **Capa Silver / Curated (`/datos/curated`):** Transformación Batch mediante Spark SQL (`etl_batch_medallion.py`), aplicando tipado estricto de esquema, limpieza de nulos y conversión al formato columnar **Apache Parquet con compresión Snappy**.
3. **Capa Real-Time / Alertas (`/datos/alertas_termicas`):** Procesamiento continuo con **Spark Structured Streaming** (`streaming_alertas_sql.py`) consumiendo eventos JSON desde el tópico de Kafka `telemetria-sensores` (puerto interno `kafka:19092`) en micro-lotes de 10 segundos. Filtra mediante Spark SQL los envíos con temperatura crítica (`temperatura_c > 8.0`) y persiste las alertas en HDFS garantizando tolerancia a fallos mediante *checkpointing* (`/checkpoints/alertas_termicas`).

---

## 3. Guía de Despliegue y Comandos Exactos Ejecutados

### Paso 0: Levantar el clúster e inicializar HDFS
Desde el directorio raíz del repositorio (`5075-lab-spark-sql-alvarezmanuel`):

```powershell
# Levantar los servicios del clúster (HDFS, Spark Master/Worker, Kafka)
docker compose -f ..\docker-compose.yml up -d

# Crear estructura de directorios en HDFS y asignar permisos
docker exec -it namenode hdfs dfs -fs hdfs://namenode:9000 -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas
docker exec -it namenode hdfs dfs -fs hdfs://namenode:9000 -chmod -R 777 /datos /checkpoints
```

### Paso 1: Procesamiento Batch (Fase 1 - Medallion)

```powershell
# Cargar el dataset origen en la capa Raw de HDFS
docker cp data\telemetria_envios.csv namenode:/tmp/telemetria_envios.csv
docker exec -it namenode hdfs dfs -fs hdfs://namenode:9000 -put -f /tmp/telemetria_envios.csv /datos/raw/

# Copiar y ejecutar el pipeline Batch hacia la capa Curated (Parquet)
docker cp src\etl_batch_medallion.py spark-master:/tmp/etl_batch_medallion.py
docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /tmp/etl_batch_medallion.py
```

### Paso 2: Procesamiento en Tiempo Real con Kafka y Structured Streaming (Fase 2)

```powershell
# Crear el tópico de telemetría en Apache Kafka
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic telemetria-sensores --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Copiar y lanzar el consumidor de Structured Streaming en segundo plano
docker cp src\streaming_alertas_sql.py spark-master:/tmp/streaming_alertas_sql.py
docker exec -d spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 --conf spark.jars.ivy=/tmp/.ivy2 /tmp/streaming_alertas_sql.py
```

Inyección de eventos JSON de prueba mediante el productor de consola de Kafka (incluyendo lecturas normales $\le 8.0^\circ\text{C}$ y rupturas térmicas $> 8.0^\circ\text{C}$):

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --topic telemetria-sensores --bootstrap-server kafka:19092
```

Eventos enviados:
```json
{"id_envio":"ENV-101","id_ruta":"RUTA-NORTE","temperatura_c":4.2,"marca_tiempo":"2026-12-03 16:45:00"}
{"id_envio":"ENV-102","id_ruta":"RUTA-SUR","temperatura_c":9.8,"marca_tiempo":"2026-12-03 16:45:05"}
{"id_envio":"ENV-103","id_ruta":"RUTA-CENTRO","temperatura_c":6.5,"marca_tiempo":"2026-12-03 16:45:10"}
{"id_envio":"ENV-104","id_ruta":"RUTA-ESTE","temperatura_c":11.4,"marca_tiempo":"2026-12-03 16:45:15"}
{"id_envio":"ENV-105","id_ruta":"RUTA-OESTE","temperatura_c":7.9,"marca_tiempo":"2026-12-03 16:45:20"}
{"id_envio":"ENV-106","id_ruta":"RUTA-SUR","temperatura_c":12.1,"marca_tiempo":"2026-12-03 16:45:25"}
```

Verificación de los ficheros `.snappy.parquet` persistidos en HDFS y consulta SQL:

```powershell
# Listar ficheros generados en HDFS
docker exec -it namenode hdfs dfs -fs hdfs://namenode:9000 -ls /datos/alertas_termicas

# Consultar alertas filtradas mediante Spark SQL
docker exec -it spark-master bash -c "/opt/spark/bin/spark-sql --master local[*] -e \"SELECT * FROM parquet.\\\`hdfs://namenode:9000/datos/alertas_termicas\\\`;\""

# Detener el proceso de streaming al finalizar la captura
docker exec spark-master pkill -f streaming_alertas_sql.py
```

### Paso 3: Auditoría de Ejecución en Spark Web UI (Fase 3)

```powershell
# Abrir sesión interactiva enlazando la Web UI al puerto 4040
docker exec -it spark-master /opt/spark/bin/pyspark --master spark://spark-master:7077 --conf spark.ui.bindAddress=0.0.0.0
```

Consulta ejecutada para auditar el DAG, el *Shuffle* (`Exchange`) y las métricas por *Stage* en `http://localhost:4040`:

```python
df = spark.read.parquet("hdfs://namenode:9000/datos/alertas_termicas")
df.groupBy("id_ruta").count().show()
```

---

## 4. Conclusiones Técnicas

* **Unificación tecnológica y eficiencia operativa:** Apache Spark permite resolver bajo una misma API declarativa (Spark SQL / DataFrames) tanto el saneamiento histórico en lote (*Batch*) como la detección de anomalías en Streaming, reduciendo la complejidad de mantenimiento.
* **Tolerancia a fallos y semántica *Exactly-Once*:** La combinación de *checkpointing* distribuido en HDFS (`/checkpoints/alertas_termicas`) junto con el registro transaccional `_spark_metadata` asegura que cada *offset* leído de Kafka se procese y persista exactamente una vez, evitando pérdidas o duplicidad de alertas.
* **Impacto del *Shuffle* y optimización adaptativa (AQE):** La auditoría en la Spark Web UI (`EvidenciaE5_1` y `EvidenciaE5_2`) demuestra la diferencia estructural entre transformaciones *narrow* (como el filtrado térmico `temperatura_c > 8.0`, ejecutado localmente en un único *Stage* sin tráfico de red) y transformaciones *wide* (como `groupBy("id_ruta")`, que introduce la operación `Exchange` y divide la ejecución en etapas). Asimismo, se constata cómo **Adaptive Query Execution (`AQEShuffleRead`)** y **`WholeStageCodegen`** optimizan dinámicamente la ejecución compactando particiones pequeñas y compilando operadores a *bytecode* nativo.
* **Optimización de almacenamiento columnar:** La persistencia final en formato **Apache Parquet con compresión Snappy** mejora la densidad de almacenamiento en HDFS y habilita técnicas de *predicate pushdown* y *column pruning* para futuras consultas analíticas de negocio.
