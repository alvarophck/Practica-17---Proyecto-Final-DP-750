# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingesta de REData (REE) → landing
# MAGIC Descarga las series de generación, demanda, balance, intercambios y precios a ficheros JSON crudos en el
# MAGIC volumen. Es **idempotente**: los tramos ya descargados se omiten. Si algún tramo falla, se registra en
# MAGIC `quality.ingest_log` y la tarea termina en error al final (para que el job lo muestre).
# MAGIC
# MAGIC | Parámetro | Valores |
# MAGIC |---|---|
# MAGIC | `modo` | `inicial` (histórico completo) o `incremental` (últimos días, con solape) |
# MAGIC | `fecha_inicio` / `fecha_fin` | opcionales, `YYYY-MM-DD`; si se informan mandan sobre `modo` |
# MAGIC | `widgets` | ids separados por coma; vacío = los verificados |
# MAGIC | `run_id` | lo rellena el job; vacío = se genera uno |

# COMMAND ----------

import os, sys, uuid
from datetime import datetime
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
dbutils.widgets.text("widgets", "")
dbutils.widgets.dropdown("sobrescribir", "false", ["false", "true"])
dbutils.widgets.text("run_id", "")
RUN_ID = dbutils.widgets.get("run_id") or f"manual-{datetime.now():%Y%m%d%H%M%S}"

# Un rango inválido (fin < inicio) lanza ValueError aquí: la tarea falla en el acto y con un mensaje claro.
inicio, fin = rango_por_modo(CFG, dbutils.widgets.get("modo"), dbutils.widgets.get("fecha_inicio"), dbutils.widgets.get("fecha_fin"))
ids = [x.strip() for x in dbutils.widgets.get("widgets").split(",") if x.strip()] or \
      [w["id"] for w in CFG["redata"]["widgets"] if w["verificado"]]
print(f"run_id={RUN_ID} | rango {inicio} -> {fin} | widgets: {ids}")

# COMMAND ----------

registros = ingesta.ingerir_redata(CFG, CFG["volumen_landing"], inicio, fin, ids=ids,
                                   sobrescribir=dbutils.widgets.get("sobrescribir") == "true")
registro.guardar_log(spark, f"{CFG['catalogo']}.quality.ingest_log", RUN_ID, registros)
print("Resumen:", ingesta.resumen(registros))

# COMMAND ----------

errores = [r for r in registros if r["estado"] == "ERROR"]
if errores:
    detalle = "\n".join(f"  - {r['objeto']} {r['inicio']}..{r['fin']}: {r['error']}" for r in errores[:10])
    raise RuntimeError(f"{len(errores)} descargas fallidas (ver quality.ingest_log, run_id={RUN_ID}):\n{detalle}")
