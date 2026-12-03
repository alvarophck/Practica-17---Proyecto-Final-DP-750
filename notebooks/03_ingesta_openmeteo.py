# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Ingesta de Open-Meteo (meteorología horaria por provincia) → landing
# MAGIC Una petición por punto y tramo de hasta 366 días. Es la fuente más voluminosa del proyecto:
# MAGIC 52 puntos × 8 variables × todas las horas del histórico. El reanálisis se consolida con unos días de
# MAGIC retraso, así que la fecha final se recorta (`openmeteo.retraso_dias` en la configuración).
# MAGIC
# MAGIC También carga la dimensión `silver.dim_punto_meteo` desde `config/fuentes.json`.

# COMMAND ----------

import os, sys
from datetime import date, datetime, timedelta
dbutils.widgets.text("repo_root", "", "Ruta del repo (vacío = automática)")
RAIZ_REPO = dbutils.widgets.get("repo_root") or os.path.abspath(os.path.join(os.getcwd(), ".."))
sys.path.insert(0, os.path.join(RAIZ_REPO, "src"))

from electrico import ingesta, registro
from electrico.config import cargar_config
from electrico.fechas import rango_por_modo

CFG = cargar_config(os.path.join(RAIZ_REPO, "config", "fuentes.json"))
dbutils.widgets.dropdown("modo", "incremental", ["inicial", "incremental"])
dbutils.widgets.text("fecha_inicio", "")
dbutils.widgets.text("fecha_fin", "")
dbutils.widgets.text("puntos", "", "ids separados por coma (vacío = los 52)")
dbutils.widgets.dropdown("sobrescribir", "false", ["false", "true"])
dbutils.widgets.text("run_id", "")
RUN_ID = dbutils.widgets.get("run_id") or f"manual-{datetime.now():%Y%m%d%H%M%S}"

inicio, fin = rango_por_modo(CFG, dbutils.widgets.get("modo"), dbutils.widgets.get("fecha_inicio"), dbutils.widgets.get("fecha_fin"))
limite = date.today() - timedelta(days=CFG["openmeteo"]["retraso_dias"])
fin = min(fin, limite)
puntos = [x.strip() for x in dbutils.widgets.get("puntos").split(",") if x.strip()] or None
print(f"run_id={RUN_ID} | rango {inicio} -> {fin} (límite por retraso del reanálisis: {limite})")

# COMMAND ----------

# Dimensión de puntos: tabla pequeña y estática, se sobrescribe completa desde la configuración.
filas = [(p["id"], p["nombre"], float(p["lat"]), float(p["lon"]), p["sistema"]) for p in CFG["openmeteo"]["puntos"]]
(spark.createDataFrame(filas, "punto_id string, nombre string, lat double, lon double, sistema string")
 .write.mode("overwrite").insertInto(f"{CFG['catalogo']}.silver.dim_punto_meteo", overwrite=True))
print(f"dim_punto_meteo: {len(filas)} puntos")

# COMMAND ----------

if inicio > fin:
    print("Nada que descargar: el rango queda por detrás del retraso del reanálisis.")
    registros = []
else:
    registros = ingesta.ingerir_openmeteo(CFG, CFG["volumen_landing"], inicio, fin, puntos=puntos,
                                          sobrescribir=dbutils.widgets.get("sobrescribir") == "true")
registro.guardar_log(spark, f"{CFG['catalogo']}.quality.ingest_log", RUN_ID, registros)
print("Resumen:", ingesta.resumen(registros))

# COMMAND ----------

errores = [r for r in registros if r["estado"] == "ERROR"]
if errores:
    detalle = "\n".join(f"  - {r['objeto']} {r['inicio']}..{r['fin']}: {r['error']}" for r in errores[:10])
    raise RuntimeError(f"{len(errores)} descargas fallidas (ver quality.ingest_log, run_id={RUN_ID}):\n{detalle}")
