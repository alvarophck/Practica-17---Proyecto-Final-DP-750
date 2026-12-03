"""Reglas de calidad de datos: validación, separación de válidos/rechazados y métricas.

Cada regla es una condición SQL que debe cumplirse. Un registro que incumple alguna se aparta a
la tabla de rechazos con el nombre de las reglas fallidas; los válidos siguen a silver.
Una condición que evalúa a NULL se considera incumplida (no se deja pasar lo dudoso).
"""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Regla:
    nombre: str
    condicion: str  # SQL que debe ser TRUE para que el registro sea válido
    descripcion: str


# --- REData (formato largo) -------------------------------------------------------------------
REGLAS_REDATA = [
    Regla("ts_no_nulo", "ts IS NOT NULL", "La marca de tiempo se interpretó correctamente"),
    Regla("serie_no_nula", "serie IS NOT NULL", "La serie tiene nombre"),
    Regla("valor_no_nulo", "valor IS NOT NULL", "El valor está presente"),
    Regla("valor_no_negativo",
          "valor IS NULL OR widget_id NOT IN ('generacion', 'demanda') OR valor >= 0",
          "Generación y demanda no pueden ser negativas (los intercambios sí)"),
    Regla("precio_en_rango",
          "valor IS NULL OR widget_id <> 'precios' OR valor BETWEEN -500 AND 4000",
          "Precio dentro de los límites armonizados del mercado (-500 a 4000 EUR/MWh)"),
]

# --- OMIE -------------------------------------------------------------------------------------
REGLAS_OMIE_BASICAS = [
    Regla("n_campos_correcto", "n_campos = 6", "La línea tiene los 6 campos esperados"),
    Regla("fecha_valida", "fecha IS NOT NULL", "La fecha se interpretó correctamente"),
    Regla("periodo_valido", "periodo BETWEEN 1 AND 100", "El periodo está entre 1 y 100"),
    Regla("precio_es_numerico", "precio_es IS NOT NULL", "El precio de España es numérico"),
    Regla("precio_pt_numerico", "precio_pt IS NOT NULL", "El precio de Portugal es numérico"),
]
REGLAS_OMIE_DOMINIO = [
    Regla("precio_es_en_rango", "precio_es BETWEEN -500 AND 4000",
          "Precio de España dentro de los límites del mercado (-500 a 4000 EUR/MWh)"),
    Regla("n_periodos_valido", "n_periodos IN (23, 24, 25, 92, 96, 100)",
          "El día tiene un número de periodos posible (horario o cuarto-horario, con cambio de hora)"),
    Regla("periodo_dentro_del_dia", "periodo <= n_periodos", "El periodo no excede los periodos del día"),
]


# --- Open-Meteo -------------------------------------------------------------------------------
def reglas_meteo(variables: list[str]) -> list[Regla]:
    """Reglas físicas por variable; solo se generan para las variables configuradas."""
    reglas = [
        Regla("ts_no_nulo", "ts IS NOT NULL", "La hora se interpretó correctamente"),
        Regla("punto_informado", "punto_id <> ''", "Se identificó el punto geográfico"),
    ]
    if "temperature_2m" in variables:
        reglas.append(Regla("dato_meteo_presente", "temperature_2m IS NOT NULL",
                            "Hay dato (las últimas horas aún no están consolidadas en el reanálisis)"))
        reglas.append(Regla("temperatura_en_rango", "temperature_2m IS NULL OR temperature_2m BETWEEN -60 AND 60",
                            "Temperatura físicamente posible en España (-60 a 60 C)"))
    if "relative_humidity_2m" in variables:
        reglas.append(Regla("humedad_en_rango",
                            "relative_humidity_2m IS NULL OR relative_humidity_2m BETWEEN 0 AND 100",
                            "Humedad relativa entre 0 y 100 %"))
    if "cloud_cover" in variables:
        reglas.append(Regla("nubosidad_en_rango", "cloud_cover IS NULL OR cloud_cover BETWEEN 0 AND 100",
                            "Nubosidad entre 0 y 100 %"))
    for v in ("wind_speed_10m", "wind_speed_100m", "shortwave_radiation", "direct_radiation", "precipitation"):
        if v in variables:
            reglas.append(Regla(f"{v}_no_negativa", f"{v} IS NULL OR {v} >= 0", f"{v} no puede ser negativa"))
    return reglas


# --- Motor ------------------------------------------------------------------------------------
def _falla(regla: Regla):
    return ~F.coalesce(F.expr(regla.condicion), F.lit(False))


def evaluar(df: DataFrame, reglas: list[Regla]) -> DataFrame:
    """Añade `_reglas_fallidas`: array con el nombre de cada regla incumplida."""
    candidatas = F.array(*[F.when(_falla(r), F.lit(r.nombre)) for r in reglas])
    return df.withColumn("_reglas_fallidas", F.filter(candidatas, lambda x: x.isNotNull()))


def separar(df: DataFrame, reglas: list[Regla], tabla_origen: str) -> tuple[DataFrame, DataFrame]:
    """Devuelve (validos, rechazados). Rechazados: tabla_origen, reglas_fallidas, registro (JSON)."""
    columnas = df.columns
    ev = evaluar(df, reglas)
    validos = ev.where(F.size("_reglas_fallidas") == 0).drop("_reglas_fallidas")
    rechazados = ev.where(F.size("_reglas_fallidas") > 0).select(
        F.lit(tabla_origen).alias("tabla_origen"),
        F.col("_reglas_fallidas").alias("reglas_fallidas"),
        F.to_json(F.struct(*columnas)).alias("registro"),
    )
    return validos, rechazados


def metricas(df: DataFrame, reglas: list[Regla], tabla: str, run_id: str) -> list[tuple]:
    """Una fila por regla: (run_id, tabla, regla, descripcion, n_total, n_fallos)."""
    agregados = [F.sum(F.when(_falla(r), 1).otherwise(0)).alias(r.nombre) for r in reglas]
    fila = df.agg(F.count(F.lit(1)).alias("_n"), *agregados).first()
    total = int(fila["_n"])
    return [(run_id, tabla, r.nombre, r.descripcion, total, int(fila[r.nombre] or 0)) for r in reglas]


# --- Reglas entre registros (no se pueden expresar fila a fila) --------------------------------
def coherencia_generacion(df_largo: DataFrame, tolerancia_pct: float) -> DataFrame:
    """Días en que la suma de tecnologías se aparta del 'Generación total' más de la tolerancia."""
    g = df_largo.where("widget_id = 'generacion'")
    por_dia = g.groupBy("fecha").agg(
        F.sum(F.when(F.col("serie") != "Generación total", F.col("valor"))).alias("suma_tecnologias"),
        F.max(F.when(F.col("serie") == "Generación total", F.col("valor"))).alias("total_publicado"),
    )
    return (
        por_dia.withColumn(
            "desviacion_pct",
            F.abs(F.col("suma_tecnologias") - F.col("total_publicado")) / F.col("total_publicado") * 100,
        )
        .where(F.col("desviacion_pct") > tolerancia_pct)
        .orderBy("fecha")
    )


def huecos_fechas(df: DataFrame, columna_fecha: str, inicio: str, fin: str) -> DataFrame:
    """Fechas del rango [inicio, fin] para las que no hay ninguna fila (completitud)."""
    calendario = df.sparkSession.sql(
        f"SELECT explode(sequence(date'{inicio}', date'{fin}')) AS {columna_fecha}"
    )
    presentes = df.select(columna_fecha).distinct()
    return calendario.join(presentes, columna_fecha, "left_anti").orderBy(columna_fecha)
