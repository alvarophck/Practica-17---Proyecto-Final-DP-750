# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Probar conexiones
# MAGIC **Ejecutar primero.** Comprueba que este workspace puede llegar a las tres fuentes y escribir en el volumen.
# MAGIC Si alguna falla (la red de la Free Edition está restringida), usa `scripts/descarga_local.py` en tu ordenador
# MAGIC y sube los ficheros al volumen (ver `docs/guia_ejecucion.md`, apartado "Plan B").

# COMMAND ----------

import os, sys
dbutils.widgets.text("repo_root", "", "Ruta del repo (vacío = automática)")
RAIZ_REPO = dbutils.widgets.get("repo_root") or os.path.abspath(os.path.join(os.getcwd(), ".."))
sys.path.insert(0, os.path.join(RAIZ_REPO, "src"))

from datetime import date, timedelta
from electrico import omie, openmeteo, redata
from electrico.config import cargar_config
from electrico.http import ErrorHTTP, descargar_texto

CFG = cargar_config(os.path.join(RAIZ_REPO, "config", "fuentes.json"))
hoy = date.today()
resultados = []

def probar(fuente, objeto, url, validar=None):
    try:
        texto, intentos = descargar_texto(url, validar=validar, intentos=4, pausa_base=2.0)
        resultados.append((fuente, objeto, "OK", f"{len(texto)} bytes en {intentos} intento(s)"))
    except ErrorHTTP as e:
        resultados.append((fuente, objeto, "ERROR", str(e)[:200]))

# COMMAND ----------

# MAGIC %md ## 1 · REData: un día de cada widget (también los no verificados)

# COMMAND ----------

ayer = hoy - timedelta(days=10)
for w in CFG["redata"]["widgets"]:
    url = redata.construir_url(w["categoria"], w["widget"], ayer, ayer, w["time_trunc"], CFG["redata"]["base_url"])
    probar("redata" + ("" if w["verificado"] else " (no verificado)"), w["id"], url, redata.validar_respuesta)

# COMMAND ----------

# MAGIC %md ## 2 · OMIE y Open-Meteo

# COMMAND ----------

probar("omie", "marginalpdbc", omie.url_marginalpdbc(hoy - timedelta(days=3)), omie.validar_fichero)
p = CFG["openmeteo"]["puntos"][0]
d = hoy - timedelta(days=15)
probar("openmeteo", p["id"],
       openmeteo.construir_url(p["lat"], p["lon"], d, d, CFG["openmeteo"]["variables"]),
       openmeteo.validador(CFG["openmeteo"]["variables"]))

# COMMAND ----------

# MAGIC %md ## 3 · Volumen de aterrizaje (escritura y lectura)

# COMMAND ----------

raiz = CFG["volumen_landing"]
try:
    os.makedirs(f"{raiz}/_prueba", exist_ok=True)
    with open(f"{raiz}/_prueba/ok.txt", "w") as f:
        f.write("ok")
    resultados.append(("volumen", raiz, "OK", "escritura y lectura correctas" if open(f"{raiz}/_prueba/ok.txt").read() == "ok" else "lectura distinta"))
except Exception as e:
    resultados.append(("volumen", raiz, "ERROR", f"{e} -> ¿ejecutaste sql/01_catalogo_y_tablas.sql?"))

# COMMAND ----------

df = spark.createDataFrame(resultados, "fuente string, objeto string, estado string, detalle string")
display(df)
fallos = [r for r in resultados if r[2] == "ERROR" and "no verificado" not in r[0]]
print("RESULTADO:", "todo correcto" if not fallos else f"{len(fallos)} comprobaciones fallan: {[r[:2] for r in fallos]}")
