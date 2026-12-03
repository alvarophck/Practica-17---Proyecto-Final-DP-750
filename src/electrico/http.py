"""Descarga HTTP con reintentos y detección de cortafuegos (sin dependencias externas).

REData está detrás de un cortafuegos (Incapsula) que, de forma intermitente,
devuelve un 403 con una página HTML en lugar del JSON. No es un error del
código: basta con reintentar con espera creciente. Este módulo lo gestiona.
"""
from __future__ import annotations

import random
import time
import urllib.request
from typing import Callable
from urllib.error import HTTPError, URLError

USER_AGENT = "Mozilla/5.0 (compatible; dp750-proyecto-educativo)"

# Códigos para los que reintentar no tiene sentido (petición mal formada, no existe, etc.)
CODIGOS_PERMANENTES = (400, 404, 410, 422)


class ErrorHTTP(Exception):
    """Error de descarga. `transitorio=True` indica que reintentar más tarde podría funcionar."""

    def __init__(self, mensaje: str, status: int | None = None, transitorio: bool = False):
        super().__init__(mensaje)
        self.status = status
        self.transitorio = transitorio


class ErrorRed(Exception):
    """Fallo de red (timeout, conexión rechazada...). Siempre transitorio."""


def es_respuesta_waf(texto: str) -> bool:
    """True si el cuerpo es la página de bloqueo del cortafuegos y no datos reales."""
    return "_incapsula_resource" in texto[:4000].lower()


def abrir_urllib(url: str, timeout: float = 60) -> tuple[int, str]:
    """Hace un GET y devuelve (status, cuerpo). No lanza excepción por códigos 4xx/5xx."""
    peticion = urllib.request.Request(
        url, headers={"User-Agent": USER_AGENT, "Accept": "application/json, text/plain, */*"}
    )
    try:
        with urllib.request.urlopen(peticion, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except HTTPError as e:
        return e.code, e.read().decode("utf-8", errors="replace")
    except (URLError, TimeoutError, ConnectionError, OSError) as e:
        raise ErrorRed(str(e)) from e


def _resumen(texto: str, n: int = 160) -> str:
    return " ".join(texto.split())[:n]


def descargar_texto(
    url: str,
    validar: Callable[[str], None] | None = None,
    intentos: int = 6,
    pausa_base: float = 3.0,
    pausa_max: float = 60.0,
    timeout: float = 60,
    abrir: Callable[[str, float], tuple[int, str]] = abrir_urllib,
    dormir: Callable[[float], None] = time.sleep,
) -> tuple[str, int]:
    """Descarga `url` con reintentos. Devuelve (texto, intentos_usados).

    - 200 y cuerpo válido -> éxito.
    - 400/404/410/422 -> ErrorHTTP no transitorio (no se reintenta).
    - 403/429/5xx, página del cortafuegos o fallo de red -> se reintenta con
      espera exponencial; si se agotan los intentos, ErrorHTTP transitorio.
    - `validar(texto)` puede lanzar ErrorHTTP; si es transitorio se reintenta.
    """
    ultimo = "sin intentos"
    for k in range(1, intentos + 1):
        try:
            status, texto = abrir(url, timeout)
        except ErrorRed as e:
            ultimo = f"red: {e}"
        else:
            if status == 200 and not es_respuesta_waf(texto):
                try:
                    if validar:
                        validar(texto)
                    return texto, k
                except ErrorHTTP as e:
                    if not e.transitorio:
                        raise
                    ultimo = str(e)
            elif status in CODIGOS_PERMANENTES:
                raise ErrorHTTP(f"HTTP {status}: {_resumen(texto)}", status=status, transitorio=False)
            else:
                ultimo = f"HTTP {status}" + (" (cortafuegos)" if es_respuesta_waf(texto) else "")
        if k < intentos:
            dormir(min(pausa_max, pausa_base * 2 ** (k - 1)) + random.uniform(0, 1))
    raise ErrorHTTP(f"Agotados {intentos} intentos ({ultimo})", transitorio=True)
