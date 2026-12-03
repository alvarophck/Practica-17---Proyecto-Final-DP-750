# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Landing → Bronze con Auto Loader
# MAGIC Auto Loader (`cloudFiles`) recuerda en el *checkpoint* qué ficheros ya leyó, así que cada ejecución
# MAGIC solo carga los ficheros nuevos. `trigger(availableNow=True)` procesa lo pendiente y termina
# MAGIC (carga incremental por lotes, sin cluster permanente).
# MAGIC
# MAGIC Bronze no interpreta nada: guarda el contenido tal cual más la ruta y el momento de carga.

# COMMAND ----------

import os, sys
dbutils.widgets.text("repo_root", "", "Ruta del repo (vacío = automática)")
RAIZ_REPO = dbutils.widgets.get("repo_root") or os.path.abspath(os.path.join(os.getcwd(), ".."))
sys.path.insert(0, os.path.join(RAIZ_REPO, "src"))

from pyspark.sql import functions as F
from electrico.config import cargar_config

CFG = cargar_config(os.path.join(RAIZ_REPO, "config", "fuentes.json"))
CAT, RAIZ, CKPT = CFG["catalogo"], CFG["volumen_landing"], CFG["volumen_checkpoints"]
ruta = F.col("_metadata.file_path")

def volcar(origen, tabla, checkpoint):
    q = (origen.writeStream.option("checkpointLocation", f"{CKPT}/{checkpoint}")
         .trigger(availableNow=True).toTable(f"{CAT}.bronze.{tabla}"))
    q.awaitTermination()
    ultimo = q.lastProgress or {}
    print(f"{tabla}: filas nuevas = {ultimo.get('numInputRows', 0)}")

# COMMAND ----------

# MAGIC %md ## REData · un registro por fichero (`wholetext`)

# COMMAND ----------

redata = (spark.readStream.format("cloudFiles")
          .option("cloudFiles.format", "text").option("wholetext", "true")
          .load(f"{RAIZ}/redata")
          .select(F.regexp_extract(ruta, r"/redata/([^/]+)/", 1).alias("widget_id"),
                  F.col("value").alias("raw_json"), ruta.alias("source_file"),
                  F.current_timestamp().alias("ingest_ts")))
volcar(redata, "redata_raw", "bronze_redata")

# COMMAND ----------

# MAGIC %md ## OMIE · un registro por línea

# COMMAND ----------

omie = (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .load(f"{RAIZ}/omie")
        .select(F.col("value").alias("linea"), ruta.alias("source_file"), F.current_timestamp().alias("ingest_ts")))
volcar(omie, "omie_raw", "bronze_omie")

# COMMAND ----------

# MAGIC %md ## Open-Meteo · un registro por fichero

# COMMAND ----------

meteo = (spark.readStream.format("cloudFiles")
         .option("cloudFiles.format", "text").option("wholetext", "true")
         .load(f"{RAIZ}/openmeteo")
         .select(F.col("value").alias("raw_json"), ruta.alias("source_file"), F.current_timestamp().alias("ingest_ts")))
volcar(meteo, "openmeteo_raw", "bronze_openmeteo")
