"""Cliente del histórico meteorológico de Open-Meteo (https://open-meteo.com/en/docs/historical-weather-api).

Sin clave de API. Uso gratuito para fines no comerciales (este proyecto es educativo); hay que
citar la fuente y respetar los límites de peticiones (se reintenta ante HTTP 429).
Respuesta esperada con `timezone=UTC`:
    {"latitude":..,"longitude":..,"elevation":..,
     "hourly_units":{...},
     "hourly":{"time":["2025-01-01T00:00",...],"temperature_2m":[...],...}}
"""
from __future__ import annotations

import json
from urllib.parse import urlencode

from .fechas import a_fecha
from .http import ErrorHTTP

URL_BASE = "https://archive-api.open-meteo.com/v1/archive"


def construir_url(lat: float, lon: float, inicio, fin, variables: list[str], base: str = URL_BASE) -> str:
    params = {
        "latitude": f"{lat:.4f}",
        "longitude": f"{lon:.4f}",
        "start_date": a_fecha(inicio).isoformat(),
        "end_date": a_fecha(fin).isoformat(),
        "hourly": ",".join(variables),
        "timezone": "UTC",
        "wind_speed_unit": "ms",
    }
    return f"{base}?{urlencode(params, safe=',')}"


def validador(variables: list[str]):
    """Devuelve una función `validar(texto)` que comprueba la estructura de la respuesta."""

    def validar(texto: str) -> None:
        try:
            j = json.loads(texto)
        except ValueError as e:
            raise ErrorHTTP(f"La respuesta no es JSON: {e}", transitorio=True) from e
        if isinstance(j, dict) and j.get("error"):
            motivo = str(j.get("reason", "sin motivo"))
            raise ErrorHTTP(f"Open-Meteo: {motivo}", transitorio="limit" in motivo.lower())
        hourly = j.get("hourly") if isinstance(j, dict) else None
        if not isinstance(hourly, dict) or "time" not in hourly:
            raise ErrorHTTP("Respuesta sin bloque 'hourly.time'", transitorio=False)
        faltan = [v for v in variables if v not in hourly]
        if faltan:
            raise ErrorHTTP(f"Faltan variables en la respuesta: {faltan}", transitorio=False)

    return validar
