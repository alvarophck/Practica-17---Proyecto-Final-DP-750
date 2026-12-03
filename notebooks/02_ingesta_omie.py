# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Ingesta de OMIE (precio marginal del mercado diario) → landing
# MAGIC Un fichero por día. Si el fichero aún no existe, OMIE responde 404: se registra como `SIN_DATOS`
# MAGIC (no es un error). En modo incremental se pide también el día siguiente, que OMIE publica a mediodía.

# COMMAND ----------

import os, sys
from datetime import datetime, timedelta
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
dbutils.widgets.dropdown("sobrescribir", "false", ["false", "true"])
dbutils.widgets.text("run_id", "")
RUN_ID = dbutils.widgets.get("run_id") or f"manual-{datetime.now():%Y%m%d%H%M%S}"

inicio, fin = rango_por_modo(CFG, dbutils.widgets.get("modo"), dbutils.widgets.get("fecha_inicio"), dbutils.widgets.get("fecha_fin"))
if dbutils.widgets.get("modo") == "incremental" and not dbutils.widgets.get("fecha_fin"):
    fin = fin + timedelta(days=1)          # precios del día siguiente, ya publicados
print(f"run_id={RUN_ID} | rango {inicio} -> {fin}")

# COMMAND ----------

registros = ingesta.ingerir_omie(CFG, CFG["volumen_landing"], inicio, fin,
                                 sobrescribir=dbutils.widgets.get("sobrescribir") == "true")
registro.guardar_log(spark, f"{CFG['catalogo']}.quality.ingest_log", RUN_ID, registros)
print("Resumen:", ingesta.resumen(registros))

# COMMAND ----------

errores = [r for r in registros if r["estado"] == "ERROR"]
if errores:
    detalle = "\n".join(f"  - {r['inicio']}: {r['error']}" for r in errores[:10])
    raise RuntimeError(f"{len(errores)} ficheros OMIE fallidos (ver quality.ingest_log, run_id={RUN_ID}):\n{detalle}")
