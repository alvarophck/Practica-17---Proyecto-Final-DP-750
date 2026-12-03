# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Bronze → Silver (limpieza, calidad y MERGE incremental)
# MAGIC Para cada fuente:
# MAGIC 1. Lee de bronze **solo lo posterior a la última carga** (marca de agua en `quality.watermark`).
# MAGIC 2. Interpreta y tipa (`electrico.transformaciones`).
# MAGIC 3. Aplica las reglas de calidad (`electrico.calidad`): lo inválido va a `quality.rechazos`, nunca a silver.
# MAGIC 4. Deduplica por la clave de negocio y hace `MERGE INTO`: inserta lo nuevo, actualiza lo que cambió
# MAGIC    y deja intacto lo idéntico (por eso se puede reconsultar un solape de días sin duplicar nada).
# MAGIC 5. Guarda métricas de calidad y avanza la marca de agua **solo si el MERGE terminó bien**.
# MAGIC
# MAGIC Es el mismo notebook para la carga inicial y para la segunda carga: la diferencia es solo qué hay en bronze.

# COMMAND ----------

import os, sys
from datetime import datetime
dbutils.widgets.text("repo_root", "", "Ruta del repo (vacío = automática)")
RAIZ_REPO = dbutils.widgets.get("repo_root") or os.path.abspath(os.path.join(os.getcwd(), ".."))
sys.path.insert(0, os.path.join(RAIZ_REPO, "src"))

from pyspark.sql import functions as F
from electrico import calidad as Q, registro as R, transformaciones as T
from electrico.config import cargar_config
from electrico.delta_utils import OMIE_PRECIOS, SERIE_LARGA, construir_merge, definicion_meteo

spark.conf.set("spark.sql.session.timeZone", "UTC")     # los timestamps de silver son siempre UTC
CFG = cargar_config(os.path.join(RAIZ_REPO, "config", "fuentes.json"))
CAT = CFG["catalogo"]
B, S, QL = f"{CAT}.bronze", f"{CAT}.silver", f"{CAT}.quality"
WM = f"{QL}.watermark"
dbutils.widgets.text("run_id", "")
RUN_ID = dbutils.widgets.get("run_id") or f"manual-{datetime.now():%Y%m%d%H%M%S}"
resumen = []

def merge_y_contar(destino, vista, definicion):
    """Ejecuta el MERGE y devuelve (insertadas, actualizadas) leyendo el historial de Delta."""
    spark.sql(construir_merge(destino, vista, definicion["claves"], definicion["columnas"], definicion["comparar"]))
    m = spark.sql(f"DESCRIBE HISTORY {destino} LIMIT 1").first()["operationMetrics"]
    return int(m.get("numTargetRowsInserted", 0)), int(m.get("numTargetRowsUpdated", 0))

print("run_id:", RUN_ID)

# COMMAND ----------

# MAGIC %md ## REData → `silver.redata_serie_larga`

# COMMAND ----------

tabla = f"{S}.redata_serie_larga"
nuevos = spark.table(f"{B}.redata_raw").where(R.filtro_nuevos(WM, "redata_serie_larga"))
largo = T.parsear_redata(nuevos)
validos, rechazados = Q.separar(largo, Q.REGLAS_REDATA, "redata_serie_larga")
metricas = Q.metricas(largo, Q.REGLAS_REDATA, "redata_serie_larga", RUN_ID)
n_leidos = metricas[0][4]
print(f"filas leídas de bronze (ya interpretadas): {n_leidos}")

if n_leidos > 0:
    T.deduplicar(validos, SERIE_LARGA["claves"]).select(*SERIE_LARGA["columnas"]).createOrReplaceTempView("origen_redata")
    ins, upd = merge_y_contar(tabla, "origen_redata", SERIE_LARGA)
    R.guardar_rechazos(rechazados, f"{QL}.rechazos", RUN_ID)
    R.guardar_watermark(WM, "redata_serie_larga", nuevos)
else:
    ins = upd = 0

# Comprobaciones entre registros (no se pueden expresar fila a fila)
serie = spark.table(tabla)
dias_gen = serie.where("widget_id = 'generacion'").select("fecha").distinct().count()
incoherentes = Q.coherencia_generacion(serie, CFG["calidad"]["tolerancia_coherencia_pct"]).count()
metricas.append((RUN_ID, "redata_serie_larga", "suma_tecnologias_igual_al_total",
                 "La suma de las tecnologías coincide con 'Generación total' (tolerancia en config)", dias_gen, incoherentes))
rango = serie.where("widget_id = 'demanda'").agg(F.min("fecha"), F.max("fecha")).first()
if rango[0] is not None:
    esperados = (rango[1] - rango[0]).days + 1
    huecos = Q.huecos_fechas(serie.where("widget_id = 'demanda'"), "fecha", str(rango[0]), str(rango[1])).count()
    metricas.append((RUN_ID, "redata_serie_larga", "sin_huecos_en_demanda", "No faltan días entre el primero y el último", esperados, huecos))
R.guardar_metricas(spark, f"{QL}.metricas_calidad", metricas)
resumen.append(("redata_serie_larga", n_leidos, ins, upd))

# COMMAND ----------

# MAGIC %md ## OMIE → `silver.omie_precios`
# MAGIC Dos fases de validación: primero el formato de cada línea; después, ya con el número de periodos de cada día
# MAGIC calculado, las reglas de dominio (precio en rango, día completo).

# COMMAND ----------

tabla = f"{S}.omie_precios"
lineas = spark.table(f"{B}.omie_raw").where(R.filtro_nuevos(WM, "omie_precios"))
parseado = T.parsear_omie(lineas)
ok1, rech1 = Q.separar(parseado, Q.REGLAS_OMIE_BASICAS, "omie_precios")
enriquecido = T.enriquecer_omie(T.deduplicar(ok1, ["fecha", "periodo"]))
ok2, rech2 = Q.separar(enriquecido, Q.REGLAS_OMIE_DOMINIO, "omie_precios")
metricas = (Q.metricas(parseado, Q.REGLAS_OMIE_BASICAS, "omie_precios", RUN_ID)
            + Q.metricas(enriquecido, Q.REGLAS_OMIE_DOMINIO, "omie_precios", RUN_ID))
n_leidos = metricas[0][4]
print(f"líneas de datos leídas de bronze: {n_leidos}")

if n_leidos > 0:
    ok2.select(*OMIE_PRECIOS["columnas"]).createOrReplaceTempView("origen_omie")
    ins, upd = merge_y_contar(tabla, "origen_omie", OMIE_PRECIOS)
    R.guardar_rechazos(rech1.unionByName(rech2), f"{QL}.rechazos", RUN_ID)
    R.guardar_watermark(WM, "omie_precios", lineas)
else:
    ins = upd = 0

omie = spark.table(tabla)
rango = omie.agg(F.min("fecha"), F.max("fecha")).first()
if rango[0] is not None:
    esperados = (rango[1] - rango[0]).days + 1
    huecos = Q.huecos_fechas(omie, "fecha", str(rango[0]), str(rango[1])).count()
    metricas.append((RUN_ID, "omie_precios", "sin_huecos_de_dias", "No faltan días entre el primero y el último", esperados, huecos))
R.guardar_metricas(spark, f"{QL}.metricas_calidad", metricas)
resumen.append(("omie_precios", n_leidos, ins, upd))

# COMMAND ----------

# MAGIC %md ## Open-Meteo → `silver.meteo_horaria`

# COMMAND ----------

tabla = f"{S}.meteo_horaria"
VARIABLES = CFG["openmeteo"]["variables"]
reglas = Q.reglas_meteo(VARIABLES)
crudo = spark.table(f"{B}.openmeteo_raw").where(R.filtro_nuevos(WM, "meteo_horaria"))
meteo = T.parsear_openmeteo(crudo, VARIABLES)
validos, rechazados = Q.separar(meteo, reglas, "meteo_horaria")
metricas = Q.metricas(meteo, reglas, "meteo_horaria", RUN_ID)
n_leidos = metricas[0][4]
print(f"horas leídas de bronze: {n_leidos}")

definicion = definicion_meteo(VARIABLES)
if n_leidos > 0:
    T.deduplicar(validos, definicion["claves"]).select(*definicion["columnas"]).createOrReplaceTempView("origen_meteo")
    ins, upd = merge_y_contar(tabla, "origen_meteo", definicion)
    R.guardar_rechazos(rechazados, f"{QL}.rechazos", RUN_ID)
    R.guardar_watermark(WM, "meteo_horaria", crudo)
else:
    ins = upd = 0
R.guardar_metricas(spark, f"{QL}.metricas_calidad", metricas)
resumen.append(("meteo_horaria", n_leidos, ins, upd))

# COMMAND ----------

display(spark.createDataFrame(resumen, "tabla string, filas_leidas long, insertadas long, actualizadas long"))
