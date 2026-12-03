"""Pruebas de las transformaciones PySpark con los ficheros REALES de data/sample."""
import json
from datetime import date, datetime, timezone

import pytest

from conftest import FIXTURES, MUESTRAS
from electrico import transformaciones as T
from electrico.config import cargar_config

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import functions as F  # noqa: E402

VARS = cargar_config()["openmeteo"]["variables"]


def bronze_redata(spark, patron="*.json"):
    filas = []
    for f in sorted((MUESTRAS / "redata").glob(patron)):
        filas.append((f.name.split("__")[0], f.read_text(encoding="utf-8"), f"/landing/redata/{f.name}"))
    df = spark.createDataFrame(filas, "widget_id string, raw_json string, source_file string")
    return df.withColumn("ingest_ts", F.current_timestamp())


def bronze_omie(spark, ymds):
    filas = []
    for ymd in ymds:
        ruta = MUESTRAS / "omie" / f"marginalpdbc_{ymd}.txt"
        filas += [(l, f"/landing/omie/{ruta.name}") for l in ruta.read_text().splitlines()]
    return spark.createDataFrame(filas, "linea string, source_file string").withColumn("ingest_ts", F.current_timestamp())


def epoch(col):
    """Segundos Unix de una columna timestamp: no depende de la zona horaria de Python."""
    return F.unix_timestamp(col)


def epoch_utc(*args):
    return int(datetime(*args, tzinfo=timezone.utc).timestamp())


def contar_valores_json(ruta):
    j = json.loads(ruta.read_text(encoding="utf-8"))
    n = 0
    for i in j["included"]:
        a = i["attributes"]
        n += len(a.get("values") or [])
        for c in a.get("content") or []:
            n += len(c["attributes"].get("values") or [])
    return n


def test_redata_cuenta_exacta_de_filas_por_widget(spark):
    largo = T.parsear_redata(bronze_redata(spark))
    por_widget = {r["widget_id"]: r["n"] for r in largo.groupBy("widget_id").agg(F.count("*").alias("n")).collect()}
    for f in (MUESTRAS / "redata").glob("*.json"):
        assert por_widget[f.name.split("__")[0]] == contar_valores_json(f), f.name
    assert por_widget["generacion"] == 17 * 3 and por_widget["precios"] == 48 + 192


def test_redata_marcas_de_tiempo_con_zona_horaria_y_fecha_local(spark):
    g = (T.parsear_redata(bronze_redata(spark, "generacion*")).where("serie = 'Nuclear'").orderBy("ts")
         .select(epoch("ts").alias("e"), "fecha", "tipo").first())
    # 2025-01-01T00:00+01:00 == 2024-12-31T23:00Z; la fecha local publicada es 2025-01-01
    assert g["e"] == epoch_utc(2024, 12, 31, 23, 0)
    assert g["fecha"] == date(2025, 1, 1) and g["tipo"] == "No-Renovable"


def test_redata_balance_anidado_conserva_el_grupo(spark):
    b = T.parsear_redata(bronze_redata(spark, "balance*"))
    assert {r["grupo"] for r in b.select("grupo").distinct().collect()} >= {"Renovable", "No-Renovable", "Total"}
    assert b.where("grupo = 'Renovable' and serie = 'Eólica'").count() == 3


def test_redata_intercambios_valores_negativos_y_grupo_francia(spark):
    f = T.parsear_redata(bronze_redata(spark, "intercambios*"))
    exp = f.where("serie = 'Exportación'").agg(F.max("valor")).first()[0]
    assert exp < 0  # las exportaciones se publican con signo negativo
    assert {r["grupo"] for r in f.select("grupo").distinct().collect()} == {"Francia"}


def test_redata_deduplicar_se_queda_con_la_ultima_ingesta(spark):
    base = T.parsear_redata(bronze_redata(spark, "demanda*"))
    nueva = base.withColumn("valor", F.col("valor") + 1).withColumn("_ingest_ts", F.col("_ingest_ts") + F.expr("interval 1 day"))
    dedup = T.deduplicar(base.unionByName(nueva), ["widget_id", "grupo", "serie", "ts"])
    assert dedup.count() == 3
    assert dedup.agg(F.min(F.col("valor") - base.agg(F.min("valor")).first()[0])).first()[0] >= 1 - 1e-9


def test_omie_cuenta_resolucion_y_cambio_de_hora(spark):
    ymds = ["20250101", "20250330", "20251026", "20251101"]
    parsed = T.parsear_omie(bronze_omie(spark, ymds))
    enr = T.enriquecer_omie(T.deduplicar(parsed, ["fecha", "periodo"]))
    por_dia = {r["fecha"].strftime("%Y%m%d"): (r["n"], r["res"]) for r in
               enr.groupBy("fecha").agg(F.count("*").alias("n"), F.first("resolucion_min").alias("res")).collect()}
    assert por_dia == {"20250101": (24, 60), "20250330": (23, 60), "20251026": (100, 15), "20251101": (96, 15)}


def test_omie_ts_utc_correcto_en_cambios_de_hora(spark):
    enr = T.enriquecer_omie(T.deduplicar(T.parsear_omie(bronze_omie(spark, ["20250101", "20250330", "20251026"])),
                                         ["fecha", "periodo"]))
    def ts(ymd, periodo):
        fecha = datetime.strptime(ymd, "%Y%m%d").date()
        fila = enr.where((F.col("fecha") == F.lit(fecha)) & (F.col("periodo") == periodo)).select(epoch("ts_utc").alias("e"))
        return fila.first()["e"]
    assert ts("20250101", 11) == epoch_utc(2025, 1, 1, 9, 0)
    assert ts("20250330", 3) == epoch_utc(2025, 3, 30, 1, 0)
    assert ts("20251026", 100) == epoch_utc(2025, 10, 26, 22, 45)
    # ningún instante repetido: UTC es monótono incluso en el cambio de hora de otoño
    assert enr.where("fecha = date'2025-10-26'").select("ts_utc").distinct().count() == 100


def test_omie_linea_corrupta_no_rompe_el_proceso_y_queda_marcada(spark):
    df = spark.createDataFrame([("2025;01;01;1;134.49;134.49;", "f"), ("2025;01;01;2;abc;131.59;", "f"),
                                ("2025;01;01;3;131.49;", "f")], "linea string, source_file string") \
        .withColumn("ingest_ts", F.current_timestamp())
    p = {r["periodo"]: r for r in T.parsear_omie(df).collect()}
    assert p[1]["precio_pt"] == 134.49 and p[1]["n_campos"] == 6
    assert p[2]["precio_pt"] is None          # 'abc' -> NULL en lugar de excepción (ANSI)
    assert p[3]["n_campos"] == 5 and p[3]["precio_es"] is None


def test_openmeteo_explota_los_arrays_por_hora(spark):
    raw = (FIXTURES / "openmeteo_formato.json").read_text()
    df = spark.createDataFrame([(raw, "/landing/openmeteo/madrid/2025-01-01_2025-01-01.json")],
                               "raw_json string, source_file string").withColumn("ingest_ts", F.current_timestamp())
    m = T.parsear_openmeteo(df, VARS).orderBy("ts").withColumn("e", epoch("ts"))
    filas = m.collect()
    assert len(filas) == 4 and {r["punto_id"] for r in filas} == {"madrid"}
    assert filas[0]["temperature_2m"] == 2.1 and filas[0]["wind_speed_100m"] == 3.1
    assert filas[3]["temperature_2m"] is None     # hora sin consolidar
    assert filas[1]["e"] == epoch_utc(2025, 1, 1, 1, 0)
