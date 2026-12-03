# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Puerta de calidad
# MAGIC Lee las métricas de la última ejecución de silver y **hace fallar el job** si alguna regla supera el umbral de
# MAGIC rechazo. Así los datos dudosos no llegan a gold (la tarea de gold depende de esta).
# MAGIC Los registros rechazados siguen disponibles en `quality.rechazos` para investigarlos.

# COMMAND ----------

import os, sys
dbutils.widgets.text("repo_root", "", "Ruta del repo (vacío = automática)")
RAIZ_REPO = dbutils.widgets.get("repo_root") or os.path.abspath(os.path.join(os.getcwd(), ".."))
sys.path.insert(0, os.path.join(RAIZ_REPO, "src"))

from pyspark.sql import functions as F
from electrico.config import cargar_config

CFG = cargar_config(os.path.join(RAIZ_REPO, "config", "fuentes.json"))
QL = f"{CFG['catalogo']}.quality"
dbutils.widgets.text("run_id", "", "Vacío = la última ejecución registrada")
dbutils.widgets.text("umbral_pct", "", "Vacío = el de la configuración")
UMBRAL = float(dbutils.widgets.get("umbral_pct") or CFG["calidad"]["umbral_rechazo_pct"])

RUN_ID = dbutils.widgets.get("run_id")
if not RUN_ID:
    RUN_ID = spark.table(f"{QL}.metricas_calidad").orderBy(F.col("medido_ts").desc()).first()["run_id"]
print(f"run_id={RUN_ID} | umbral de rechazo: {UMBRAL}%")

# COMMAND ----------

m = (spark.table(f"{QL}.metricas_calidad").where(F.col("run_id") == RUN_ID)
     .withColumn("pct_fallos", F.round(F.col("n_fallos") / F.greatest(F.col("n_total"), F.lit(1)) * 100, 3)))
display(m.select("tabla", "regla", "n_total", "n_fallos", "pct_fallos").orderBy(F.col("pct_fallos").desc()))

# COMMAND ----------

superan = m.where(F.col("pct_fallos") > UMBRAL).collect()
if superan:
    lista = "\n".join(f"  - {r['tabla']}.{r['regla']}: {r['n_fallos']} de {r['n_total']} ({r['pct_fallos']}%)" for r in superan)
    raise RuntimeError(f"Puerta de calidad NO superada (umbral {UMBRAL}%), run_id={RUN_ID}:\n{lista}\n"
                       f"Revisa quality.rechazos WHERE run_id = '{RUN_ID}'.")
print("Puerta de calidad superada." if m.count() else "Sin métricas para este run_id (no había datos nuevos).")
