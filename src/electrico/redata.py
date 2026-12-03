"""Cliente de la API REData de Red Eléctrica de España (https://www.ree.es/es/apidatos).

Hechos verificados contra la API real (diciembre 2026):
  * GET sin clave:  /es/datos/{categoria}/{widget}?start_date=..&end_date=..&time_trunc=..
  * time_trunc=day admite como máximo 366 días por petición.
  * generacion/estructura-generacion y demanda/evolucion solo existen a nivel diario.
  * mercados/precios-mercados-tiempo-real admite time_trunc=hour (el spot llega en tramos de 15 min).
"""
from __future__ import annotations

import json

from .fechas import a_fecha
from .http import ErrorHTTP

BASE_URL = "https://apidatos.ree.es/es/datos"


def construir_url(categoria: str, widget: str, inicio, fin, time_trunc: str, base: str = BASE_URL) -> str:
    ini, fi = a_fecha(inicio), a_fecha(fin)
    return (
        f"{base}/{categoria}/{widget}"
        f"?start_date={ini.isoformat()}T00:00&end_date={fi.isoformat()}T23:59&time_trunc={time_trunc}"
    )


def validar_respuesta(texto: str) -> None:
    """Comprueba que el cuerpo es un JSON:API de REData con datos y no un error."""
    try:
        j = json.loads(texto)
    except ValueError as e:
        raise ErrorHTTP(f"La respuesta no es JSON: {e}", transitorio=True) from e
    if isinstance(j, dict) and j.get("errors"):
        e = j["errors"][0]
        detalle = e.get("description") or e.get("detail") or e.get("title")
        try:
            status = int(e.get("status"))
        except (TypeError, ValueError):
            status = None
        raise ErrorHTTP(f"REData devolvió error {status}: {detalle}", status=status, transitorio=False)
    if not (isinstance(j, dict) and isinstance(j.get("included"), list)):
        raise ErrorHTTP("JSON sin la clave 'included': formato inesperado", transitorio=False)
