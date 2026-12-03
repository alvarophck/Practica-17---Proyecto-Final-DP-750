"""Generación de sentencias MERGE INTO para las cargas incrementales a Delta Lake."""
from __future__ import annotations


def construir_merge(destino: str, origen: str, claves: list[str], columnas: list[str],
                    comparar: list[str]) -> str:
    """Devuelve un MERGE que inserta lo nuevo y actualiza solo lo que realmente ha cambiado.

    - ON: igualdad null-safe (<=>) sobre las claves de negocio.
    - UPDATE solo si algún campo de `comparar` difiere: así una reconsulta de datos idénticos
      (el solape de la segunda carga) no reescribe filas ni infla el historial de Delta.
    - Los campos técnicos (_ingest_ts, _fuente_archivo) se actualizan cuando hay cambio real.
    """
    faltan = [c for c in claves + comparar if c not in columnas]
    if faltan:
        raise ValueError(f"Columnas no presentes en la lista de columnas: {faltan}")
    on = " AND ".join(f"t.{k} <=> s.{k}" for k in claves)
    cambio = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in comparar)
    sets = ", ".join(f"t.{c} = s.{c}" for c in columnas if c not in claves)
    cols = ", ".join(columnas)
    vals = ", ".join(f"s.{c}" for c in columnas)
    return (
        f"MERGE INTO {destino} AS t\n"
        f"USING {origen} AS s\n"
        f"ON {on}\n"
        f"WHEN MATCHED AND ({cambio}) THEN UPDATE SET {sets}\n"
        f"WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})"
    )


# --- Definición de las tablas silver cargadas con MERGE (claves de negocio y columnas) ----------
# Se usan tanto en el notebook de silver como en los tests, para que no puedan divergir.
SERIE_LARGA = {
    "claves": ["widget_id", "grupo", "serie", "ts"],
    "columnas": ["widget_id", "grupo", "serie", "tipo", "ts", "fecha", "valor", "porcentaje",
                 "_fuente_archivo", "_ingest_ts"],
    "comparar": ["valor", "porcentaje"],
}

OMIE_PRECIOS = {
    "claves": ["fecha", "periodo"],
    "columnas": ["fecha", "periodo", "ts_utc", "resolucion_min", "n_periodos", "precio_pt", "precio_es",
                 "_fuente_archivo", "_ingest_ts"],
    "comparar": ["precio_pt", "precio_es"],
}


def definicion_meteo(variables: list[str]) -> dict:
    return {
        "claves": ["punto_id", "ts"],
        "columnas": ["punto_id", "ts"] + list(variables) + ["lat_celda", "lon_celda", "_fuente_archivo", "_ingest_ts"],
        "comparar": list(variables),
    }
