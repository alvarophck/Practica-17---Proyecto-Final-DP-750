"""Ejecuta el SQL REAL del repositorio (sql/01 y notebooks/07) en local sobre datos reales.

Se omiten solo las sentencias propias de Unity Catalog (CREATE CATALOG, USE CATALOG, CREATE VOLUME).
Los resultados se comparan contra cálculos independientes hechos con Python sobre los JSON/TXT de origen.
"""
import json
import re

import pytest

from conftest import FIXTURES, MUESTRAS, RAIZ
from electrico import omie
from electrico import transformaciones as T
from electrico.config import cargar_config
from electrico.delta_utils import OMIE_PRECIOS, SERIE_LARGA, definicion_meteo

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import functions as F  # noqa: E402

from test_transformaciones import bronze_omie, bronze_redata  # noqa: E402

CFG = cargar_config()
SOLO_UC = re.compile(r"^\s*(CREATE CATALOG|USE CATALOG|CREATE VOLUME)", re.I)
# Liquid clustering (CLUSTER BY) es una función de Databricks: el Delta local no la soporta, así que se
# quita solo aquí. Es lo único del DDL que se valida únicamente en el workspace.
CLUSTER_BY = re.compile(r"\s*CLUSTER BY\s*\([^)]*\)", re.I)


def sentencias(texto: str) -> list[str]:
    sin_comentarios = "\n".join(l for l in texto.splitlines() if not l.strip().startswith("--"))
    sentencias_ = [s.strip() for s in sin_comentarios.split(";") if s.strip() and not SOLO_UC.match(s)]
    return [CLUSTER_BY.sub("", s) for s in sentencias_]


def sentencias_notebook_sql(ruta) -> list[str]:
    celdas = ruta.read_text(encoding="utf-8").split("-- COMMAND ----------")
    return [s for c in celdas for s in sentencias(c)]


@pytest.fixture(scope="module")
def lakehouse(spark):
    if "DeltaSparkSessionExtension" not in spark.conf.get("spark.sql.extensions", ""):
        pytest.skip("delta-spark no disponible")
    for s in ("silver", "gold", "quality", "bronze", "landing"):
        spark.sql(f"DROP SCHEMA IF EXISTS {s} CASCADE")
    for sql in sentencias((RAIZ / "sql" / "01_catalogo_y_tablas.sql").read_text(encoding="utf-8")):
        spark.sql(sql)

    largo = T.deduplicar(T.parsear_redata(bronze_redata(spark)), SERIE_LARGA["claves"])
    largo.select(*SERIE_LARGA["columnas"]).write.insertInto("silver.redata_serie_larga")

    omie_df = T.enriquecer_omie(T.deduplicar(
        T.parsear_omie(bronze_omie(spark, ["20250101", "20250330", "20251026", "20251101"])), ["fecha", "periodo"]))
    omie_df.select(*OMIE_PRECIOS["columnas"]).write.insertInto("silver.omie_precios")

    raw = (FIXTURES / "openmeteo_formato.json").read_text()
    meteo_bronze = spark.createDataFrame([(raw, "/landing/openmeteo/madrid/2025-01-01_2025-01-01.json")],
                                         "raw_json string, source_file string").withColumn("ingest_ts", F.current_timestamp())
    cols = definicion_meteo(CFG["openmeteo"]["variables"])["columnas"]
    T.parsear_openmeteo(meteo_bronze, CFG["openmeteo"]["variables"]).select(*cols).write.insertInto("silver.meteo_horaria")

    puntos = [(p["id"], p["nombre"], float(p["lat"]), float(p["lon"]), p["sistema"]) for p in CFG["openmeteo"]["puntos"]]
    spark.createDataFrame(puntos, "punto_id string, nombre string, lat double, lon double, sistema string") \
        .write.insertInto("silver.dim_punto_meteo")

    for sql in sentencias_notebook_sql(RAIZ / "notebooks" / "07_gold_marts.sql"):
        spark.sql(sql)
    return spark


def test_dim_tecnologia_cubre_las_17_series_de_generacion_reales(lakehouse):
    j = json.loads((MUESTRAS / "redata" / "generacion__day__2025-01-01_2025-01-03.json").read_text())
    series = {i["type"] for i in j["included"]}
    dim = {r[0] for r in lakehouse.table("silver.dim_tecnologia").select("tecnologia").collect()}
    assert series == dim


def test_mix_generacion_suma_100_por_ciento_y_cuadra_con_el_json(lakehouse):
    mix = lakehouse.table("gold.mart_mix_generacion_mensual")
    assert mix.count() == 16 and mix.agg(F.sum("pct_sobre_total")).first()[0] == pytest.approx(1.0)
    assert mix.first()["dias_con_dato"] == 3
    j = json.loads((MUESTRAS / "redata" / "generacion__day__2025-01-01_2025-01-03.json").read_text())
    esperado = sum(v["value"] for i in j["included"] if i["type"] == "Eólica" for v in i["attributes"]["values"])
    eolica = mix.where("tecnologia = 'Eólica'").first()["mwh"]
    assert eolica == pytest.approx(esperado)


def test_intercambios_saldo_mensual_es_la_suma_de_los_tres_dias(lakehouse):
    j = json.loads((MUESTRAS / "redata" / "intercambios_francia__day__2025-01-01_2025-01-03.json").read_text())
    saldo = sum(v["value"] for i in j["included"] if i["type"] == "saldo" for v in i["attributes"]["values"])
    fila = lakehouse.table("gold.mart_intercambios_mensual").first()
    assert fila["frontera"] == "Francia" and fila["dias_con_dato"] == 3
    assert fila["saldo_mwh"] == pytest.approx(saldo)
    assert fila["exportacion_mwh"] < 0 < fila["importacion_mwh"]


def test_precio_demanda_diario_cuadra_con_omie_y_redata(lakehouse):
    m = {str(r["fecha"]): r for r in lakehouse.table("gold.mart_precio_demanda_diario").collect()}
    assert set(m) == {"2025-01-01", "2025-03-30", "2025-10-26", "2025-11-01"}
    p = [f["precio_es"] for f in omie.parsear((MUESTRAS / "omie" / "marginalpdbc_20250101.txt").read_text())]
    assert m["2025-01-01"]["precio_medio_es"] == pytest.approx(sum(p) / len(p))
    assert m["2025-01-01"]["precio_min_es"] == min(p) and m["2025-01-01"]["resolucion_min"] == 60
    assert m["2025-11-01"]["resolucion_min"] == 15
    assert m["2025-01-01"]["demanda_mwh"] == pytest.approx(585942.98)
    assert 0 < m["2025-01-01"]["pct_renovable"] < 1
    assert m["2025-01-01"]["pvpc_medio"] > 0 and m["2025-11-01"]["demanda_mwh"] is None  # sin demanda cargada ese día


def test_horas_con_precio_cero_se_miden_en_horas_aunque_el_periodo_sea_de_15_min(lakehouse):
    cuartos = [f for f in omie.parsear((MUESTRAS / "omie" / "marginalpdbc_20251101.txt").read_text()) if f["precio_es"] <= 0]
    esperado = len(cuartos) * 15 / 60
    m = lakehouse.table("gold.mart_precio_demanda_diario").where("fecha = date'2025-11-01'").first()
    assert m["horas_precio_cero_o_negativo"] == pytest.approx(esperado)


def test_meteo_y_temperatura_usan_la_media_ignorando_horas_sin_dato(lakehouse):
    meteo = lakehouse.table("gold.mart_meteo_renovables_diario").first()
    assert str(meteo["fecha"]) == "2025-01-01" and meteo["puntos_con_dato"] == 1
    assert meteo["viento_100m_medio_ms"] == pytest.approx((3.1 + 3.5 + 4.2) / 3)   # la hora nula no cuenta
    assert meteo["eolica_mwh"] > 0 and meteo["solar_fv_mwh"] > 0
    t = lakehouse.table("gold.mart_temperatura_demanda_diario").first()
    assert t["temperatura_media_c"] == pytest.approx((2.1 + 1.8 + 1.5) / 3)
    assert t["grados_dia_calefaccion"] == pytest.approx(15 - 1.8) and t["grados_dia_refrigeracion"] == 0


def test_eventos_de_precio_extremo_solo_incluye_dias_con_precio_no_positivo(lakehouse):
    ev = lakehouse.table("gold.mart_eventos_precio_extremo")
    assert ev.where("horas_precio_cero_o_negativo <= 0").count() == 0
    assert {r[0] for r in lakehouse.table("gold.mart_precio_demanda_diario")
            .where("horas_precio_cero_o_negativo > 0").select(F.col("fecha").cast("string")).collect()} == \
           {r[0] for r in ev.select(F.col("fecha").cast("string")).collect()}


def test_todas_las_tablas_de_quality_existen(lakehouse):
    esperadas = {"rechazos", "metricas_calidad", "ingest_log", "benchmark"}
    assert esperadas <= {r["tableName"] for r in lakehouse.sql("SHOW TABLES IN quality").collect()}


def test_tablas_de_control_se_escriben_y_el_watermark_avanza(lakehouse):
    from electrico import registro
    from electrico import calidad as Q

    spark = lakehouse
    registro.guardar_log(spark, "quality.ingest_log", "run1", [
        {"fuente": "omie", "objeto": "marginalpdbc", "inicio": "2025-01-01", "fin": "2025-01-01",
         "estado": "SIN_DATOS", "intentos": 1, "bytes": 0, "error": "HTTP 404"}])
    assert spark.table("quality.ingest_log").first()["estado"] == "SIN_DATOS"

    reglas = Q.REGLAS_OMIE_BASICAS
    df = spark.createDataFrame([("2025;01;01;1;a;1;", "f")], "linea string, source_file string") \
        .withColumn("ingest_ts", F.current_timestamp())
    _, rech = Q.separar(T.parsear_omie(df), reglas, "omie_precios")
    registro.guardar_rechazos(rech, "quality.rechazos", "run1")
    r = spark.table("quality.rechazos").first()
    assert r["run_id"] == "run1" and list(r["reglas_fallidas"]) == ["precio_pt_numerico"]  # 'a' no es un precio

    registro.guardar_metricas(spark, "quality.metricas_calidad", Q.metricas(T.parsear_omie(df), reglas, "omie_precios", "run1"))
    assert spark.table("quality.metricas_calidad").where("n_fallos > 0").count() >= 1

    # Marca de agua: la primera vez entra todo; después solo lo posterior a lo ya procesado.
    bronze = spark.createDataFrame([("a", "2026-12-01 10:00:00"), ("b", "2026-12-02 10:00:00")], "k string, t string") \
        .select("k", F.expr("timestamp(t)").alias("ingest_ts"))
    filtro = registro.filtro_nuevos("quality.watermark", "tabla_x")
    assert bronze.where(filtro).count() == 2
    registro.guardar_watermark("quality.watermark", "tabla_x", bronze)
    assert bronze.where(filtro).count() == 0
    nuevo = spark.createDataFrame([("c", "2026-12-03 10:00:00")], "k string, t string") \
        .select("k", F.expr("timestamp(t)").alias("ingest_ts"))
    assert bronze.unionByName(nuevo).where(filtro).count() == 1
