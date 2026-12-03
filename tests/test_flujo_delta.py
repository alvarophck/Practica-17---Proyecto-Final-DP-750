"""Carga inicial + segunda carga con MERGE sobre Delta Lake (local), con datos reales de REData.

Es la prueba del bloque D: demuestra qué ocurre al procesar una segunda carga que solapa con la
primera (sin duplicados), y cómo se actualiza un valor revisado dejando rastro en el historial.
"""
import pytest

from conftest import MUESTRAS
from electrico import calidad as Q
from electrico import transformaciones as T
from electrico.delta_utils import SERIE_LARGA, construir_merge

pytest.importorskip("pyspark")
from pyspark.sql import functions as F  # noqa: E402

TABLA = "silver_test.redata_serie_larga"


@pytest.fixture(scope="module")
def delta(spark):
    if "DeltaSparkSessionExtension" not in spark.conf.get("spark.sql.extensions", ""):
        pytest.skip("delta-spark no disponible")
    spark.sql("CREATE SCHEMA IF NOT EXISTS silver_test")
    spark.sql(f"DROP TABLE IF EXISTS {TABLA}")
    spark.sql(f"""CREATE TABLE {TABLA} (widget_id STRING, grupo STRING, serie STRING, tipo STRING, ts TIMESTAMP,
        fecha DATE, valor DOUBLE, porcentaje DOUBLE, _fuente_archivo STRING, _ingest_ts TIMESTAMP) USING DELTA""")
    return spark


def bronze(spark, ruta, ingest):
    df = spark.createDataFrame([("generacion", ruta.read_text(encoding="utf-8"), f"/landing/{ruta.name}")],
                               "widget_id string, raw_json string, source_file string")
    return df.withColumn("ingest_ts", F.expr(f"timestamp'{ingest}'"))


def cargar(spark, df_bronze):
    """Misma secuencia que el notebook 05: parsear -> validar -> deduplicar -> MERGE."""
    largo = T.parsear_redata(df_bronze)
    validos, _ = Q.separar(largo, Q.REGLAS_REDATA, "redata_serie_larga")
    T.deduplicar(validos, SERIE_LARGA["claves"]).createOrReplaceTempView("origen")
    spark.sql(construir_merge(TABLA, "origen", SERIE_LARGA["claves"], SERIE_LARGA["columnas"], SERIE_LARGA["comparar"]))
    ultima = spark.sql(f"DESCRIBE HISTORY {TABLA} LIMIT 1").first()
    m = ultima["operationMetrics"]
    return {k: int(m.get(k, 0)) for k in ("numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsDeleted")}


def test_carga_inicial_segunda_carga_con_solape_y_revision(delta):
    spark = delta
    primera = MUESTRAS / "redata" / "generacion__day__2025-01-01_2025-01-03.json"
    segunda = MUESTRAS / "segunda_carga" / "generacion__day__2025-01-03_2025-01-06.json"

    # 1) Carga inicial: 3 días x 17 series
    m1 = cargar(spark, bronze(spark, primera, "2026-12-01 10:00:00"))
    assert m1["numTargetRowsInserted"] == 51 and spark.table(TABLA).count() == 51

    # 2) Segunda carga: ventana real de 4 días que solapa el día 03 -> solo entran los 3 días nuevos
    m2 = cargar(spark, bronze(spark, segunda, "2026-12-02 10:00:00"))
    assert m2["numTargetRowsInserted"] == 51          # días 4, 5 y 6
    assert m2["numTargetRowsUpdated"] == 0            # el día solapado es idéntico: no se reescribe
    assert spark.table(TABLA).count() == 102          # 6 días x 17 series, sin duplicados
    duplicados = spark.table(TABLA).groupBy("widget_id", "grupo", "serie", "ts").count().where("count > 1").count()
    assert duplicados == 0

    # 3) Revisión de un dato: REE corrige la eólica del día 03 -> UPDATE de una sola fila
    revisado = segunda.read_text(encoding="utf-8").replace(
        '"datetime":"2025-01-03T00:00:00.000+01:00"', '"datetime":"2025-01-03T00:00:00.000+01:00"')
    import json
    j = json.loads(revisado)
    eolica = next(i for i in j["included"] if i["type"] == "Eólica")
    valor_original = eolica["attributes"]["values"][0]["value"]
    eolica["attributes"]["values"][0]["value"] = valor_original + 1000.0
    df_rev = spark.createDataFrame([("generacion", json.dumps(j), "/landing/revision.json")],
                                   "widget_id string, raw_json string, source_file string") \
        .withColumn("ingest_ts", F.expr("timestamp'2026-12-03 10:00:00'"))
    m3 = cargar(spark, df_rev)
    assert m3["numTargetRowsUpdated"] == 1 and m3["numTargetRowsInserted"] == 0
    assert spark.table(TABLA).count() == 102
    nuevo = spark.table(TABLA).where("serie = 'Eólica' and fecha = date'2025-01-03'").first()["valor"]
    assert nuevo == pytest.approx(valor_original + 1000.0)

    # 4) Historial: la versión previa a la revisión sigue siendo consultable (viaje en el tiempo)
    versiones = spark.sql(f"DESCRIBE HISTORY {TABLA}").where("operation = 'MERGE'").count()
    assert versiones == 3
    antes = spark.sql(f"SELECT valor FROM {TABLA} VERSION AS OF 2 WHERE serie = 'Eólica' AND fecha = date'2025-01-03'").first()["valor"]
    assert antes == pytest.approx(valor_original)
