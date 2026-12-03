"""Escritura de las tablas de control (log de ingesta, rechazos, métricas, marcas de agua)."""
from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

_LOG = ("run_id string, fuente string, objeto string, inicio date, fin date, estado string, "
        "intentos int, bytes bigint, error string")
_METRICAS = "run_id string, tabla string, regla string, descripcion string, n_total bigint, n_fallos bigint"


def guardar_log(spark: SparkSession, tabla: str, run_id: str, registros: list[dict]) -> None:
    if not registros:
        return
    filas = [(run_id, r["fuente"], r["objeto"], date.fromisoformat(r["inicio"]), date.fromisoformat(r["fin"]),
              r["estado"], int(r["intentos"]), int(r["bytes"]), r["error"]) for r in registros]
    spark.createDataFrame(filas, _LOG).withColumn("log_ts", F.current_timestamp()).write.mode("append").insertInto(tabla)


def guardar_rechazos(rechazados: DataFrame, tabla: str, run_id: str) -> None:
    (rechazados.withColumn("run_id", F.lit(run_id)).withColumn("rechazado_ts", F.current_timestamp())
     .select("tabla_origen", "reglas_fallidas", "registro", "run_id", "rechazado_ts")
     .write.mode("append").insertInto(tabla))


def guardar_metricas(spark: SparkSession, tabla: str, filas: list[tuple]) -> None:
    if not filas:
        return
    (spark.createDataFrame(filas, _METRICAS).withColumn("medido_ts", F.current_timestamp())
     .write.mode("append").insertInto(tabla))


def filtro_nuevos(tabla_wm: str, tabla: str) -> str:
    """Expresión SQL que deja solo las filas de bronze posteriores a la última carga de `tabla`.

    Se resuelve dentro de Spark (subconsulta) para no pasar timestamps por Python y evitar
    desajustes de zona horaria.
    """
    return (f"ingest_ts > (SELECT coalesce(max(ultimo_ingest_ts), timestamp'1900-01-01') "
            f"FROM {tabla_wm} WHERE tabla = '{tabla}')")


def guardar_watermark(tabla_wm: str, tabla: str, procesado: DataFrame) -> None:
    """Registra el mayor ingest_ts de las filas de bronze que se acaban de procesar."""
    (procesado.agg(F.max("ingest_ts").alias("ultimo_ingest_ts"))
     .where("ultimo_ingest_ts IS NOT NULL")
     .select(F.lit(tabla).alias("tabla"), "ultimo_ingest_ts", F.current_timestamp().alias("actualizado_ts"))
     .write.mode("append").insertInto(tabla_wm))
