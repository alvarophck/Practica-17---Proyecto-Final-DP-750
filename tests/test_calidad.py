"""Pruebas de las reglas de calidad: qué pasa cuando llegan datos que las incumplen."""
import pytest

from conftest import MUESTRAS
from electrico import calidad as Q
from electrico import transformaciones as T
from electrico.config import cargar_config

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import functions as F  # noqa: E402

from test_transformaciones import bronze_omie, bronze_redata  # noqa: E402

VARS = cargar_config()["openmeteo"]["variables"]


def largo(spark, filas):
    return spark.createDataFrame(
        filas, "widget_id string, grupo string, serie string, ts timestamp, valor double"
    ).withColumn("ts", F.coalesce(F.col("ts"), F.lit(None)))


def test_los_datos_reales_de_redata_cumplen_todas_las_reglas(spark):
    df = T.parsear_redata(bronze_redata(spark))
    validos, rechazados = Q.separar(df, Q.REGLAS_REDATA, "redata_serie_larga")
    assert rechazados.count() == 0 and validos.count() == df.count()


def test_generacion_negativa_y_valor_nulo_se_rechazan_con_su_motivo(spark):
    df = largo(spark, [
        ("generacion", "", "Eólica", None, -5.0),      # negativa y sin marca de tiempo
        ("generacion", "", "Nuclear", None, None),     # sin valor
        ("intercambios_francia", "Francia", "Exportación", None, -2400.0),  # negativo pero legítimo
    ])
    df = df.withColumn("ts", F.current_timestamp())
    df = df.withColumn("ts", F.when(F.col("serie") == "Eólica", F.lit(None)).otherwise(F.col("ts")))
    validos, rechazados = Q.separar(df, Q.REGLAS_REDATA, "redata_serie_larga")
    motivos = {r["registro"].split('"serie":"')[1].split('"')[0]: set(r["reglas_fallidas"]) for r in rechazados.collect()}
    assert motivos["Eólica"] == {"ts_no_nulo", "valor_no_negativo"}
    assert motivos["Nuclear"] == {"valor_no_nulo"}
    assert [r["serie"] for r in validos.collect()] == ["Exportación"]


def test_precio_fuera_de_los_limites_del_mercado_se_rechaza(spark):
    df = largo(spark, [("precios", "", "Precio mercado spot", None, 9999.0), ("precios", "", "PVPC", None, 150.0)]) \
        .withColumn("ts", F.current_timestamp())
    validos, rechazados = Q.separar(df, Q.REGLAS_REDATA, "t")
    assert rechazados.count() == 1 and validos.first()["serie"] == "PVPC"


def test_omie_real_pasa_las_dos_fases_de_validacion(spark):
    ymds = ["20250101", "20250330", "20251026", "20251101"]
    parsed = T.parsear_omie(bronze_omie(spark, ymds))
    ok1, rech1 = Q.separar(parsed, Q.REGLAS_OMIE_BASICAS, "omie")
    enr = T.enriquecer_omie(T.deduplicar(ok1, ["fecha", "periodo"]))
    ok2, rech2 = Q.separar(enr, Q.REGLAS_OMIE_DOMINIO, "omie")
    assert rech1.count() == 0 and rech2.count() == 0 and ok2.count() == 24 + 23 + 100 + 96


def test_omie_dia_incompleto_y_precio_absurdo_se_rechazan(spark):
    lineas = [f"2025;05;01;{p};50.0;50.0;" for p in range(1, 11)]          # solo 10 periodos: día incompleto
    lineas += ["2025;05;02;1;99999;99999;"] + [f"2025;05;02;{p};40;40;" for p in range(2, 25)]  # precio absurdo
    df = spark.createDataFrame([(l, "f") for l in lineas], "linea string, source_file string") \
        .withColumn("ingest_ts", F.current_timestamp())
    ok1, _ = Q.separar(T.parsear_omie(df), Q.REGLAS_OMIE_BASICAS, "omie")
    enr = T.enriquecer_omie(T.deduplicar(ok1, ["fecha", "periodo"]))
    ok2, rech = Q.separar(enr, Q.REGLAS_OMIE_DOMINIO, "omie")
    motivos = [set(r["reglas_fallidas"]) for r in rech.collect()]
    assert sum("n_periodos_valido" in m for m in motivos) == 10     # todo el día incompleto
    assert sum("precio_es_en_rango" in m for m in motivos) == 1
    assert ok2.count() == 23


def test_metricas_cuentan_fallos_por_regla(spark):
    df = largo(spark, [("generacion", "", "a", None, -1.0), ("generacion", "", "b", None, 5.0),
                       ("generacion", "", "c", None, None)]).withColumn("ts", F.current_timestamp())
    m = {r[2]: r for r in Q.metricas(df, Q.REGLAS_REDATA, "t", "run1")}
    assert m["valor_no_negativo"][4:] == (3, 1) and m["valor_no_nulo"][4:] == (3, 1)


def test_meteo_reglas_fisicas(spark):
    schema = "punto_id string, ts timestamp, temperature_2m double, relative_humidity_2m double, cloud_cover double, " \
             "wind_speed_10m double, wind_speed_100m double, shortwave_radiation double, direct_radiation double, precipitation double"
    df = spark.createDataFrame([
        ("madrid", None, 10.0, 50.0, 20.0, 3.0, 5.0, 100.0, 50.0, 0.0),
        ("madrid", None, 99.0, 50.0, 20.0, 3.0, 5.0, 100.0, 50.0, 0.0),       # 99 C
        ("madrid", None, None, None, None, None, None, None, None, None),     # sin dato
        ("madrid", None, 10.0, 120.0, 20.0, -1.0, 5.0, -3.0, 50.0, 0.0),      # humedad, viento y radiación imposibles
    ], schema).withColumn("ts", F.current_timestamp())
    _, rech = Q.separar(df, Q.reglas_meteo(VARS), "meteo_horaria")
    fallos = sorted(tuple(sorted(r["reglas_fallidas"])) for r in rech.collect())
    assert ("temperatura_en_rango",) in fallos and ("dato_meteo_presente",) in fallos
    assert ("humedad_en_rango", "shortwave_radiation_no_negativa", "wind_speed_10m_no_negativa") in fallos


def test_coherencia_de_generacion_real_y_alterada(spark):
    real = T.parsear_redata(bronze_redata(spark, "generacion*"))
    assert Q.coherencia_generacion(real, 0.5).count() == 0
    alterada = real.withColumn("valor", F.when((F.col("serie") == "Eólica") & (F.col("fecha") == F.lit("2025-01-02").cast("date")),
                                               F.col("valor") + 50000).otherwise(F.col("valor")))
    r = Q.coherencia_generacion(alterada, 0.5).collect()
    assert len(r) == 1 and str(r[0]["fecha"]) == "2025-01-02" and r[0]["desviacion_pct"] > 5


def test_huecos_de_fechas_detecta_los_dias_que_faltan(spark):
    df = spark.createDataFrame([("2025-01-01",), ("2025-01-02",), ("2025-01-05",)], "d string") \
        .select(F.col("d").cast("date").alias("fecha"))
    assert [str(r["fecha"]) for r in Q.huecos_fechas(df, "fecha", "2025-01-01", "2025-01-06").collect()] == \
        ["2025-01-03", "2025-01-04", "2025-01-06"]
