# spark_streaming_consumer.py
# Recibe datos desde Kafka y los procesa en tiempo real con Spark Streaming
# ------------------------------------------

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, count
from pyspark.sql.types import StructType, StructField, StringType, FloatType, IntegerType

# Crear sesión de Spark
spark = SparkSession.builder.appName("KafkaSparkStreaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Leer datos desde Kafka (topic 'ventas_data')
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "ventas_data") \
    .load()

# Definir el esquema de los datos recibidos
schema = StructType([
    StructField("id_cliente", IntegerType()),
    StructField("producto", StringType()),
    StructField("cantidad", IntegerType()),
    StructField("precio_unitario", FloatType()),
    StructField("region", StringType()),
    StructField("timestamp", StringType())
])

# Convertir los mensajes JSON en columnas estructuradas
ventas = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

# Calcular precio promedio y número de ventas por región cada minuto
ventas_agrupadas = ventas \
    .groupBy(window(col("timestamp"), "1 minute"), col("region")) \
    .agg(
        avg("precio_unitario").alias("precio_promedio"),
        count("id_cliente").alias("num_ventas")
    )

# Mostrar los resultados en consola en modo streaming
query = ventas_agrupadas.writeStream \
    .outputMode("complete") \
    .format("console") \
    .start()

query.awaitTermination()