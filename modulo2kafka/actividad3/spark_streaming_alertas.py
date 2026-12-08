from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, window
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# Inicializar SparkSession
spark = SparkSession.builder \
    .appName("TelemetriaIoTStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Esquema del JSON que llega desde Kafka
esquema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("temperatura", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

# Leer el stream desde Kafka (usando el nombre interno del contenedor en Docker)
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "telemetria-bruta") \
    .option("startingOffsets", "latest") \
    .load()

# Parsear el JSON
df_telemetria = df_kafka.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), esquema).alias("data")) \
    .select("data.*")

# Procesamiento en streaming: calcular temperatura promedio y máxima por sensor
df_resumen = df_telemetria.groupBy("sensor_id") \
    .agg(
        avg("temperatura").alias("temp_promedio")
    )

# Mostrar resultados en consola en tiempo real
query = df_resumen.writeStream \
    .outputMode("complete") \
    .format("console") \
    .start()

query.awaitTermination()