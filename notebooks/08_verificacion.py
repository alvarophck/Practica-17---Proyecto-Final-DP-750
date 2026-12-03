# Databricks notebook source
# MAGIC %md
# MAGIC # 08 · Verificación de la carga
# MAGIC Evidencias para el PDF: recuento por capa, qué hizo cada `MERGE`, comparación origen ↔ resultado,
# MAGIC conciliación entre dos fuentes independientes y viaje en el tiempo de Delta.

# COMMAND ----------

import os, sys
dbutils.widgets.text("repo_root", "", "Ruta del repo (vacío = automática)")
RAIZ_REPO = dbutils.widgets.get("repo_root") or os.path.abspath(os.path.join(os.getcwd(), ".."))
sys.path.insert(0, os.path.join(RAIZ_REPO, "src"))
from pyspark.sql import functions as F
from electrico.config import cargar_config
CFG = cargar_config(os.path.join(RAIZ_REPO, "config", "fuentes.json"))
CAT = CFG["catalogo"]
spark.sql(f"USE CATALOG {CAT}")

# COMMAND ----------

# MAGIC %md ## 1 · Recuento de filas por capa

# COMMAND ----------

tablas = ["bronze.redata_raw", "bronze.omie_raw", "bronze.openmeteo_raw",
          "silver.redata_serie_larga", "silver.omie_precios", "silver.meteo_horaria",
          "gold.mart_mix_generacion_mensual", "gold.mart_precio_demanda_diario", "gold.mart_intercambios_mensual",
          "gold.mart_meteo_renovables_diario", "gold.mart_eventos_precio_extremo", "gold.mart_temperatura_demanda_diario",
          "quality.rechazos"]
display(spark.createDataFrame([(t, spark.table(t).count()) for t in tablas], "tabla string, filas long"))

# COMMAND ----------

# MAGIC %md ## 2 · Qué hizo cada MERGE (historial de Delta)
# MAGIC `numTargetRowsInserted` son filas nuevas; `numTargetRowsUpdated`, valores que cambiaron. Una segunda carga que solo
# MAGIC reconsulta días ya cargados e idénticos debe mostrar **0 actualizadas**.

# COMMAND ----------

for t in ["silver.redata_serie_larga", "silver.omie_precios", "silver.meteo_horaria"]:
    print("=====", t)
    h = spark.sql(f"DESCRIBE HISTORY {t}").where("operation = 'MERGE'")
    display(h.select("version", "timestamp",
                     F.col("operationMetrics.numSourceRows").alias("filas_origen"),
                     F.col("operationMetrics.numTargetRowsInserted").alias("insertadas"),
                     F.col("operationMetrics.numTargetRowsUpdated").alias("actualizadas")).orderBy("version"))

# COMMAND ----------

# MAGIC %md ## 3 · Origen vs resultado: no hay duplicados ni pérdidas

# COMMAND ----------

# Ningún duplicado por clave de negocio
display(spark.sql("""
  SELECT 'redata_serie_larga' AS tabla, COUNT(*) AS claves_duplicadas FROM (
    SELECT widget_id, grupo, serie, ts FROM silver.redata_serie_larga GROUP BY ALL HAVING COUNT(*) > 1)
  UNION ALL SELECT 'omie_precios', COUNT(*) FROM (
    SELECT fecha, periodo FROM silver.omie_precios GROUP BY ALL HAVING COUNT(*) > 1)
  UNION ALL SELECT 'meteo_horaria', COUNT(*) FROM (
    SELECT punto_id, ts FROM silver.meteo_horaria GROUP BY ALL HAVING COUNT(*) > 1)"""))

# COMMAND ----------

# Cada línea de datos de OMIE en bronze acaba en silver o en rechazos (quitando duplicados por re-descarga)
display(spark.sql("""
  SELECT
    (SELECT COUNT(DISTINCT source_file, linea) FROM bronze.omie_raw
       WHERE linea RLIKE '^[0-9]{4};') AS lineas_de_datos_en_bronze,
    (SELECT COUNT(*) FROM silver.omie_precios) AS filas_en_silver,
    (SELECT COUNT(*) FROM quality.rechazos WHERE tabla_origen = 'omie_precios') AS filas_rechazadas"""))

# COMMAND ----------

# Coherencia interna: la suma de tecnologías es el total publicado por REE
display(spark.sql("""
  SELECT fecha,
         SUM(CASE WHEN serie <> 'Generación total' THEN valor END) AS suma_tecnologias,
         MAX(CASE WHEN serie =  'Generación total' THEN valor END) AS total_publicado,
         ROUND(ABS(SUM(CASE WHEN serie <> 'Generación total' THEN valor END)
                 - MAX(CASE WHEN serie = 'Generación total' THEN valor END)), 3) AS diferencia_mwh
  FROM silver.redata_serie_larga WHERE widget_id = 'generacion'
  GROUP BY fecha ORDER BY diferencia_mwh DESC LIMIT 10"""))

# COMMAND ----------

# MAGIC %md ## 4 · Conciliación entre dos fuentes independientes
# MAGIC El precio spot lo publican OMIE (fichero) y REData (API). Si ambas pipelines son correctas, coinciden.

# COMMAND ----------

display(spark.sql("""
  WITH redata AS (
    SELECT ts, valor AS spot_redata FROM silver.redata_serie_larga
    WHERE widget_id = 'precios' AND serie = 'Precio mercado spot'),
  cmp AS (
    SELECT o.ts_utc, o.precio_es AS spot_omie, r.spot_redata, ABS(o.precio_es - r.spot_redata) AS diferencia
    FROM silver.omie_precios o JOIN redata r ON o.ts_utc = r.ts)
  SELECT COUNT(*) AS periodos_comparados,
         SUM(CASE WHEN diferencia > 0.01 THEN 1 ELSE 0 END) AS periodos_con_diferencia,
         ROUND(MAX(diferencia), 4) AS diferencia_maxima
  FROM cmp"""))

# COMMAND ----------

# MAGIC %md ## 5 · Viaje en el tiempo
# MAGIC Se puede consultar la tabla tal como estaba antes de la segunda carga.

# COMMAND ----------

versiones = spark.sql("DESCRIBE HISTORY silver.redata_serie_larga").where("operation = 'MERGE'").orderBy("version").collect()
if len(versiones) >= 2:
    v_ini, v_ult = versiones[0]["version"], versiones[-1]["version"]
    display(spark.sql(f"""
      SELECT 'tras la carga inicial (v{v_ini})' AS momento, COUNT(*) AS filas, MAX(fecha) AS ultimo_dia FROM silver.redata_serie_larga VERSION AS OF {v_ini}
      UNION ALL SELECT 'actual (v{v_ult})', COUNT(*), MAX(fecha) FROM silver.redata_serie_larga"""))
else:
    print("Aún solo hay una carga: ejecuta la segunda carga (modo incremental) y vuelve a lanzar esta celda.")
