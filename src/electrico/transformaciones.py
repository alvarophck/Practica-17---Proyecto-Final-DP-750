"""Transformaciones PySpark bronze -> silver.

Las funciones reciben y devuelven DataFrames, sin leer ni escribir tablas, para poder probarlas
en local con ficheros reales de data/sample. Requieren que la sesión use la zona horaria UTC:
    spark.conf.set("spark.sql.session.timeZone", "UTC")
Con ANSI activado (por defecto en Databricks serverless y Spark 4) un valor mal formado
lanzaría un error, así que se usan try_cast / try_to_timestamp: lo inválido pasa a NULL y lo
detecta después la capa de calidad, en lugar de romper el proceso.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .esquemas import FORMATO_TS_OPENMETEO, FORMATO_TS_REDATA, REDATA_DDL, openmeteo_ddl


def parsear_redata(df: DataFrame) -> DataFrame:
    """JSON:API de REData -> formato largo (una fila por serie y marca de tiempo).

    Entrada: widget_id, raw_json, source_file, ingest_ts.
    Salida:  widget_id, grupo, serie, tipo, ts, fecha, valor, porcentaje, _fuente_archivo, _ingest_ts.
    """
    parseado = df.select("widget_id", "source_file", "ingest_ts", F.from_json("raw_json", REDATA_DDL).alias("j"))
    incluidos = parseado.select("widget_id", "source_file", "ingest_ts", F.explode("j.included").alias("i"))

    directas = (
        incluidos.where(F.col("i.attributes.values").isNotNull())
        .select(
            "widget_id", "source_file", "ingest_ts",
            F.col("i.groupId").alias("grupo"),
            F.col("i.type").alias("serie"),
            F.col("i.attributes.type").alias("tipo"),
            F.explode("i.attributes.values").alias("v"),
        )
    )
    anidadas = (
        incluidos.where(F.col("i.attributes.content").isNotNull())
        .select("widget_id", "source_file", "ingest_ts", F.col("i.type").alias("grupo"),
                F.explode("i.attributes.content").alias("c"))
        .select(
            "widget_id", "source_file", "ingest_ts", "grupo",
            F.col("c.attributes.title").alias("serie"),
            F.col("c.attributes.type").alias("tipo"),
            F.explode("c.attributes.values").alias("v"),
        )
    )
    return directas.unionByName(anidadas).select(
        "widget_id",
        F.coalesce("grupo", F.lit("")).alias("grupo"),
        "serie",
        "tipo",
        F.expr(f"try_to_timestamp(v.datetime, \"{FORMATO_TS_REDATA}\")").alias("ts"),
        # Fecha local tal como la publica REE (los primeros 10 caracteres del texto).
        F.expr("try_cast(substring(v.datetime, 1, 10) as date)").alias("fecha"),
        F.col("v.value").alias("valor"),
        F.col("v.percentage").alias("porcentaje"),
        F.col("source_file").alias("_fuente_archivo"),
        F.col("ingest_ts").alias("_ingest_ts"),
    )


def parsear_omie(df: DataFrame) -> DataFrame:
    """Líneas del fichero marginalpdbc -> filas (fecha, periodo, precio_pt, precio_es).

    Entrada: linea, source_file, ingest_ts (una fila por línea de texto).
    Se descartan la cabecera y la línea final '*'. Se conserva `n_campos` para validar el formato.
    """
    lineas = df.where(
        (F.length(F.trim("linea")) > 0)
        & ~F.upper(F.trim("linea")).startswith("MARGINALPDBC")
        & (F.trim("linea") != "*")
    )
    partes = lineas.withColumn("p", F.split(F.regexp_replace(F.trim("linea"), ";$", ""), ";"))
    return partes.select(
        F.expr("try_cast(concat_ws('-', try_element_at(p, 1), try_element_at(p, 2), try_element_at(p, 3)) as date)").alias("fecha"),
        F.expr("try_cast(try_element_at(p, 4) as int)").alias("periodo"),
        F.expr("try_cast(try_element_at(p, 5) as double)").alias("precio_pt"),
        F.expr("try_cast(try_element_at(p, 6) as double)").alias("precio_es"),
        F.size("p").alias("n_campos"),
        F.col("source_file").alias("_fuente_archivo"),
        F.col("ingest_ts").alias("_ingest_ts"),
    )


def enriquecer_omie(df: DataFrame) -> DataFrame:
    """Añade n_periodos, resolucion_min y ts_utc (inicio del periodo en UTC).

    Parte de la medianoche local de Madrid y suma duraciones absolutas, de modo que los días de
    cambio de hora (23/25 horas o 92/100 cuartos de hora) quedan correctos sin casos especiales.
    El DataFrame debe venir deduplicado por (fecha, periodo).
    """
    con_n = df.withColumn("n_periodos", F.count(F.lit(1)).over(Window.partitionBy("fecha")))
    con_res = con_n.withColumn("resolucion_min", F.when(F.col("n_periodos") <= 25, 60).otherwise(15))
    return con_res.withColumn(
        "ts_utc",
        F.expr(
            "to_utc_timestamp(cast(fecha as timestamp), 'Europe/Madrid') "
            "+ make_interval(0, 0, 0, 0, 0, (periodo - 1) * resolucion_min, 0)"
        ),
    )


def parsear_openmeteo(df: DataFrame, variables: list[str]) -> DataFrame:
    """JSON de Open-Meteo (arrays paralelos por variable) -> una fila por punto y hora.

    Entrada: raw_json, source_file, ingest_ts. El punto se extrae de la ruta /openmeteo/<punto>/.
    """
    j = df.select("source_file", "ingest_ts", F.from_json("raw_json", openmeteo_ddl(variables)).alias("j"))
    columnas = [F.col("j.hourly.time").alias("time")] + [F.col(f"j.hourly.{v}").alias(v) for v in variables]
    z = j.select(
        "source_file", "ingest_ts",
        F.col("j.latitude").alias("lat_celda"),
        F.col("j.longitude").alias("lon_celda"),
        F.explode(F.arrays_zip(*columnas)).alias("h"),
    )
    return z.select(
        F.regexp_extract("source_file", r"/openmeteo/([^/]+)/", 1).alias("punto_id"),
        F.expr(f"try_to_timestamp(h.time, \"{FORMATO_TS_OPENMETEO}\")").alias("ts"),
        *[F.col(f"h.{v}").alias(v) for v in variables],
        "lat_celda",
        "lon_celda",
        F.col("source_file").alias("_fuente_archivo"),
        F.col("ingest_ts").alias("_ingest_ts"),
    )


def deduplicar(df: DataFrame, claves: list[str], orden: str = "_ingest_ts") -> DataFrame:
    """Se queda con la fila más reciente de cada clave de negocio.

    Es necesario porque la carga incremental solapa unos días con la anterior (para recoger
    revisiones) y el mismo dato puede llegar en dos ficheros. MERGE exige claves únicas en el origen.
    """
    w = Window.partitionBy(*claves).orderBy(F.col(orden).desc(), F.col("_fuente_archivo").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
