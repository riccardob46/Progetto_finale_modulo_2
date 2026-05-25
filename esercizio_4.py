from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
import os

# ====================================== CONFIGURAZIONE INIZIALE ======================================
os.environ["PYSPARK_PYTHON"] = r"C:\Users\logic\Desktop\PROGRAMMAZIONE\GitHub\Progetto_finale_modulo_2\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\Users\logic\Desktop\PROGRAMMAZIONE\GitHub\Progetto_finale_modulo_2\.venv\Scripts\python.exe"
os.environ['HADOOP_HOME'] = r"C:\hadoop"
os.environ['PATH'] = os.environ['HADOOP_HOME'] + r'\bin;' + os.environ['PATH']

# ====================================== ESERCIZIO 4 ======================================
print("=== ESERCIZIO 4: Real-Time Streaming ===")

spark = SparkSession.builder \
    .appName("MegaShop-RealTime-Streaming") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

JSON_DIR = "./data_local/json"

# Definizione schema file in ingresso
json_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("region_id", IntegerType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("amount", DoubleType(), True),
    StructField("ts", StringType(), True),
    StructField("year", IntegerType(), True),
    StructField("month", IntegerType(), True)
])

# Creazione stream 
print(f"Avvio monitoraggio della cartella: {JSON_DIR}...")
streaming_df = spark.readStream \
    .schema(json_schema) \
    .json(JSON_DIR)

# Calcolo in tempo reale del numero totale di transazioni per region_id
streaming_counts = streaming_df.groupBy("region_id").count()

# Stampa dell'aggiornamento a video
query = streaming_counts.writeStream \
    .outputMode("complete") \
    .format("console") \
    .start()

# Mantenimento dello stream attivo in attesa di nuovi file
query.awaitTermination()