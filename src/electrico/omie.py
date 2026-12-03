"""Precios marginales del mercado diario (OMIE), fichero `marginalpdbc`.

Formato verificado con ficheros reales:
    MARGINALPDBC;
    2025;01;01;1;134.49;134.49;      <- año;mes;día;periodo;precio Portugal;precio España;
    ...
    *
  * La segunda columna de precio es España (coincide con el spot de REData).
  * Cambio de esquema real: hasta 2025 un día tiene 24 periodos horarios (23 y 25 los días de
    cambio de hora); en otoño de 2025 el mercado pasa a periodos de 15 minutos (96, y 92/100
    los días de cambio de hora). El parser acepta ambas resoluciones.
  * Si aún no existe el fichero del día, OMIE responde 404 con una página HTML.
"""
from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

from .fechas import a_fecha
from .http import ErrorHTTP

URL_PLANTILLA = "https://www.omie.es/es/file-download?parents=marginalpdbc&filename=marginalpdbc_{ymd}.1"
ZONA = ZoneInfo("Europe/Madrid")
PERIODOS_VALIDOS = (23, 24, 25, 92, 96, 100)


class ErrorFormatoOmie(ValueError):
    pass


def url_marginalpdbc(fecha) -> str:
    return URL_PLANTILLA.format(ymd=a_fecha(fecha).strftime("%Y%m%d"))


def validar_fichero(texto: str) -> None:
    if not texto.lstrip().upper().startswith("MARGINALPDBC"):
        raise ErrorHTTP("El fichero no tiene la cabecera MARGINALPDBC", transitorio=False)


def parsear(texto: str) -> list[dict]:
    """Convierte el contenido del fichero en filas (fecha, periodo, precio_pt, precio_es)."""
    filas = []
    for numero, linea in enumerate(texto.splitlines(), start=1):
        linea = linea.strip()
        if not linea or linea.upper().startswith("MARGINALPDBC") or linea == "*":
            continue
        partes = linea.rstrip(";").split(";")
        if len(partes) != 6:
            raise ErrorFormatoOmie(f"Línea {numero}: se esperaban 6 campos y hay {len(partes)}: {linea!r}")
        anio, mes, dia, periodo, precio_pt, precio_es = partes
        filas.append(
            {
                "fecha": date(int(anio), int(mes), int(dia)),
                "periodo": int(periodo),
                "precio_pt": float(precio_pt),
                "precio_es": float(precio_es),
            }
        )
    return filas


def resolucion_minutos(n_periodos: int) -> int:
    """60 si el día tiene 23-25 periodos (horario), 15 si tiene 92-100 (cuarto-horario)."""
    if n_periodos not in PERIODOS_VALIDOS:
        raise ErrorFormatoOmie(f"Número de periodos inesperado: {n_periodos}")
    return 60 if n_periodos <= 25 else 15


def instante_utc(fecha, periodo: int, n_periodos: int) -> datetime:
    """Instante UTC en que empieza el `periodo` (1..n) del día `fecha`.

    Se parte de la medianoche local de Madrid y se suman duraciones absolutas, de modo que
    los días de cambio de hora (23/25 horas) quedan bien sin tratamiento especial.
    """
    f = a_fecha(fecha)
    resolucion = resolucion_minutos(n_periodos)
    medianoche = datetime.combine(f, time.min, tzinfo=ZONA).astimezone(timezone.utc)
    return medianoche + timedelta(minutes=(periodo - 1) * resolucion)
