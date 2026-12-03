# Databricks notebook source
# MAGIC %md
# MAGIC # 09 · Optimización (BLOQUE G): `silver.meteo_horaria`
# MAGIC **Hipótesis.** La tabla meteorológica es la más grande y se consulta casi siempre filtrando por punto y por
# MAGIC rango de fechas. Tras muchos `MERGE` acumula ficheros pequeños y sin ningún orden físico, así que una consulta
# MAGIC selectiva lee más datos de los necesarios. Aplicar **liquid clustering por (punto_id, ts)** y compactar con
# MAGIC `OPTIMIZE` debería reducir lo leído en la consulta selectiva (Q1) y no cambiar apenas la que recorre toda la tabla (Q2).
# MAGIC
# MAGIC **Cómo se mide.** Cada consulta se ejecuta 3 veces con `write.format("noop")`, que ejecuta el plan completo sin
# MAGIC pasar por la caché de resultados. Se guarda la mediana en `quality.benchmark`. Además, se anotan a mano del
# MAGIC **Query Profile** (Historial de consultas → la consulta → "Query Profile") los ficheros y bytes leídos.
# MAGIC Una mejora pequeña, nula o negativa también es un resultado válido y se explica.

# COMMAND ----------

import os, sys, statistics, time
dbutils.widgets.text("repo_root", "", "Ruta del repo (vacío = automática)")
RAIZ_REPO = dbutils.widgets.get("repo_root") or os.path.abspath(os.path.join(os.getcwd(), ".."))
sys.path.insert(0, os.path.join(RAIZ_REPO, "src"))
from pyspark.sql import functions as F
from electrico.config import cargar_config
CFG = cargar_config(os.path.join(RAIZ_REPO, "config", "fuentes.json"))
CAT = CFG["catalogo"]
spark.sql(f"USE CATALOG {CAT}")
TABLA = "silver.meteo_horaria"

CONSULTAS = {
    "Q1_selectiva_2_puntos_6_meses": """
        SELECT punto_id, date_trunc('month', ts) AS mes, AVG(wind_speed_100m) AS viento
        FROM silver.meteo_horaria
        WHERE punto_id IN ('zaragoza', 'a_coruna') AND ts >= '2024-01-01' AND ts < '2024-07-01'
        GROUP BY punto_id, date_trunc('month', ts)""",
    "Q2_agregacion_toda_la_tabla": """
        SELECT date_trunc('month', ts) AS mes, AVG(temperature_2m) AS temp, AVG(shortwave_radiation) AS radiacion
        FROM silver.meteo_horaria GROUP BY date_trunc('month', ts)""",
}

def medir(sql, repeticiones=3):
    tiempos = []
    for _ in range(repeticiones):
        t0 = time.perf_counter()
        spark.sql(sql).write.format("noop").mode("overwrite").save()
        tiempos.append(time.perf_counter() - t0)
    return statistics.median(tiempos), tiempos

def detalle():
    d = spark.sql(f"DESCRIBE DETAIL {TABLA}").first()
    return d["numFiles"], round(d["sizeInBytes"] / 1024 / 1024, 1), d["clusteringColumns"]

resultados = []

def registrar(fase):
    n, mb, cluster = detalle()
    notas = f"{n} ficheros, {mb} MB, clustering={cluster}"
    for nombre, sql in CONSULTAS.items():
        mediana, todos = medir(sql)
        print(f"[{fase}] {nombre}: mediana {mediana:.2f} s  (ejecuciones: {[round(x, 2) for x in todos]})")
        resultados.append((nombre, fase, round(mediana, 3), None, notas))
    print(f"[{fase}] {notas}")

# COMMAND ----------

# MAGIC %md ## 1 · Estado inicial

# COMMAND ----------

print("Filas:", spark.table(TABLA).count())
registrar("antes")
display(spark.sql(f"EXPLAIN FORMATTED {CONSULTAS['Q1_selectiva_2_puntos_6_meses']}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Optimización: liquid clustering por (punto_id, ts) + `OPTIMIZE`
# MAGIC `CLUSTER BY` reorganiza los datos para que las filas de un mismo punto y rango de fechas queden en pocos ficheros
# MAGIC (el motor puede saltarse el resto). `OPTIMIZE` aplica el clustering y compacta los ficheros pequeños.
# MAGIC **No se ejecuta `VACUUM`**: borraría ficheros antiguos y dejaría de funcionar el viaje en el tiempo de
# MAGIC `08_verificacion` (por defecto conserva 7 días; reducirlo exige desactivar una protección).

# COMMAND ----------

try:
    spark.sql(f"ALTER TABLE {TABLA} CLUSTER BY (punto_id, ts)")
    spark.sql(f"OPTIMIZE {TABLA}")
    tecnica = "liquid clustering (punto_id, ts) + OPTIMIZE"
except Exception as e:                       # p. ej. si el workspace no admite liquid clustering
    print("CLUSTER BY no disponible, se usa Z-ORDER:", str(e)[:150])
    spark.sql(f"OPTIMIZE {TABLA} ZORDER BY (punto_id, ts)")
    tecnica = "OPTIMIZE ZORDER BY (punto_id, ts)"
print("Técnica aplicada:", tecnica)

# COMMAND ----------

# MAGIC %md ## 3 · Estado final

# COMMAND ----------

registrar("despues")

# COMMAND ----------

filas = [(p, f, s, None, n) for (p, f, s, _, n) in resultados]
(spark.createDataFrame(filas, "prueba string, fase string, segundos double, filas_leidas bigint, notas string")
 .withColumn("medido_ts", F.current_timestamp()).write.mode("append").insertInto("quality.benchmark"))

display(spark.sql("""
  SELECT prueba,
         MAX(CASE WHEN fase = 'antes'   THEN segundos END) AS segundos_antes,
         MAX(CASE WHEN fase = 'despues' THEN segundos END) AS segundos_despues,
         ROUND(MAX(CASE WHEN fase = 'antes' THEN segundos END) / MAX(CASE WHEN fase = 'despues' THEN segundos END), 2) AS mejora_x
  FROM quality.benchmark WHERE medido_ts > current_timestamp() - INTERVAL 1 HOUR
  GROUP BY prueba"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Qué anotar para el informe
# MAGIC * Tiempos antes/después de Q1 y Q2 (tabla de arriba).
# MAGIC * Del **Query Profile** de Q1 antes y después: *Files read*, *Bytes read*, *Files pruned* y *Rows scanned*.
# MAGIC * Número y tamaño de ficheros (`DESCRIBE DETAIL`, impreso arriba).
# MAGIC * Interpretación: si Q1 mejora y Q2 no, la hipótesis se confirma (el clustering ayuda a filtros selectivos y no a
# MAGIC   barridos completos). Si la tabla es pequeña, la mejora puede ser mínima: el arranque del cómputo domina el tiempo.
