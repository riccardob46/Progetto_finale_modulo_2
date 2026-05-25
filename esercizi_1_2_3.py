import os
import glob
import pandas as pd
import dask.dataframe as dd
import matplotlib.pyplot as plt
import seaborn as sns
import matplotlib.ticker as ticker
from pyspark.sql import SparkSession

# ====================================== CONFIGURAZIONE INIZIALE ======================================

#Percorsi
JSON_DIR = "./data_local/json"
PARQUET_DIR = "./data_local/parquet"
OUTPUT_DIR = "./data_local/processed_sales"

os.environ["PYSPARK_PYTHON"] = r"C:\Users\logic\Desktop\PROGRAMMAZIONE\GitHub\Progetto_finale_modulo_2\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\Users\logic\Desktop\PROGRAMMAZIONE\GitHub\Progetto_finale_modulo_2\.venv\Scripts\python.exe"
os.environ['HADOOP_HOME'] = r"C:\hadoop"
os.environ['PATH'] = os.environ['HADOOP_HOME'] + r'\bin;' + os.environ['PATH']

# Inizializzazione Spark
spark = SparkSession.builder \
    .appName("MegaShop-Data-Pipeline") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

# ====================================== ESERCIZIO 1 ======================================
print("=== ESERCIZIO 1: Pandas ===")

json_files = glob.glob(os.path.join(JSON_DIR, "*.jsonl"))
total_amount_pandas = 0.0

# Lettura file con ciclo for e calcolo somma colonna 'amount' per ogni file
for file_path in json_files:
    df_chunk = pd.read_json(file_path, lines=True)
    total_amount_pandas += df_chunk["amount"].sum()

print(f"Numero di file JSON analizzati: {len(json_files)}")
print(f"Totale generale 'amount' calcolato con Pandas: €{total_amount_pandas:,.2f}\n")

print("=== ESERCIZIO 1: Dask ===")

# Lettura Dask
ddf = dd.read_json(os.path.join(JSON_DIR, "transactions_part_*.jsonl"), lines=True)

# Raggruppamento per 'region_id' perché nel file "generator.py" non viene creato 'payment_type' come richiede la consegna del progetto
print("Calcolo della media degli importi raggruppati per region_id tramite Dask...") 
grouped_dask = ddf.groupby("region_id")["amount"].mean()
result = grouped_dask.compute()
print("\nRisultato finale (Media Importi per Regione):")
print(result)

# ====================================== ESERCIZIO 2 ======================================
print("\n=== ESERCIZIO 2: Pipeline ETL con PySpark ===")

# Caricamento tabelle
batch_files = glob.glob(os.path.join(PARQUET_DIR, "transactions_batch_*.parquet"))

if not batch_files:
    raise FileNotFoundError(f"Non ho trovato file batch in: {PARQUET_DIR}")

df_transactions = spark.read.parquet(*batch_files)

df_products = spark.read.parquet(os.path.join(PARQUET_DIR, "products.parquet"))
df_regions = spark.read.parquet(os.path.join(PARQUET_DIR, "regions.parquet"))

# JOIN Transazioni / Prodotti per ottenere 'category'
df_enriched = df_transactions.join(df_products, on="product_id", how="inner")

# JOIN con Regioni per ottenere 'region_name'
df_final = df_enriched.join(df_regions, on="region_id", how="inner")

# Creazione DF pulito
df_clean = df_final.select(
    "transaction_id",
    "region_name",
    "category",
    "amount",
    "year"
)

# Salvataggio in formato parquet partizionato per 'year'
df_clean.write \
    .mode("overwrite") \
    .partitionBy("year") \
    .parquet(OUTPUT_DIR)

print("Pipeline ETL completata con successo!")

# ====================================== ESERCIZIO 3 ======================================
print("\n=== ESERCIZIO 3: Data Visualization ===")

# Lettura DF da Esercizio 2
df_sales = spark.read.parquet(OUTPUT_DIR)

# Calcolo fatturato totale per categoria
df_category_revenue = df_sales.groupby("category").sum("amount") \
    .withColumnRenamed("sum(amount)", "total_revenue")


# Conversione in Pandas
pdf_revenue = df_category_revenue.toPandas()
pdf_revenue = pdf_revenue.sort_values(by="total_revenue", ascending=False)
print(pdf_revenue)

# Creazione Grafico a barre
plt.figure(figsize=(10, 6))
sns.set_theme(style="whitegrid")

ax = sns.barplot(
    x="category", 
    y="total_revenue", 
    data=pdf_revenue, 
    palette="Blues_r"
)

plt.title("Fatturato Totale per Categoria di Prodotto - MegaShop", fontsize=14, fontweight='bold')
plt.xlabel("Categoria", fontsize=12)
plt.ylabel("Fatturato Totale (€)", fontsize=12)

formatter = ticker.FuncFormatter(lambda x, pos: f'€{x:,.0f}')
ax.yaxis.set_major_formatter(formatter)
plt.tight_layout()

output_image = "fatturato_per_categoria.png"
plt.savefig(output_image, dpi=300)
print(f"Grafico salvato con successo come '{output_image}'")
plt.show()

# Chiusura sessione
spark.stop()