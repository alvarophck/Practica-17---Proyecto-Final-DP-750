"""Descarga de las tres fuentes hacia la zona de aterrizaje (landing).

Cada función escribe ficheros crudos (sin transformar) en `raiz`, que puede ser un volumen de
Unity Catalog (/Volumes/...) o una carpeta local, y devuelve un registro por objeto descargado
(estado OK / OMITIDO / SIN_DATOS / ERROR) para guardarlo en la tabla de log de ingesta.
Los ficheros ya existentes se omiten, de modo que relanzar una carga es idempotente.
"""
from __future__ import annotations

import os
import time
from typing import Callable

from . import omie, openmeteo, redata
from .fechas import a_fecha, dias, trozos
from .http import ErrorHTTP, descargar_texto


def ruta_redata(raiz: str, widget_id: str, time_trunc: str, ini, fin) -> str:
    return f"{raiz}/redata/{widget_id}/{time_trunc}/{a_fecha(ini)}_{a_fecha(fin)}.json"


def ruta_omie(raiz: str, fecha) -> str:
    return f"{raiz}/omie/marginalpdbc/marginalpdbc_{a_fecha(fecha):%Y%m%d}.txt"


def ruta_meteo(raiz: str, punto_id: str, ini, fin) -> str:
    return f"{raiz}/openmeteo/{punto_id}/{a_fecha(ini)}_{a_fecha(fin)}.json"


def _escribir(ruta: str, texto: str) -> int:
    os.makedirs(os.path.dirname(ruta), exist_ok=True)
    with open(ruta, "w", encoding="utf-8") as f:
        f.write(texto)
    return len(texto.encode("utf-8"))


def _registro(fuente, objeto, ini, fin, estado, intentos=0, nbytes=0, error=None) -> dict:
    return {
        "fuente": fuente,
        "objeto": objeto,
        "inicio": str(a_fecha(ini)),
        "fin": str(a_fecha(fin)),
        "estado": estado,
        "intentos": intentos,
        "bytes": nbytes,
        "error": error,
    }


def _descargar_a_fichero(fuente, objeto, ini, fin, url, ruta, validar, cfg, sobrescribir, descargar):
    """Descarga `url` a `ruta` y devuelve el registro; no propaga ErrorHTTP."""
    if os.path.exists(ruta) and not sobrescribir:
        return _registro(fuente, objeto, ini, fin, "OMITIDO")
    http = cfg["http"]
    try:
        texto, intentos = descargar(
            url, validar=validar, intentos=http["intentos"], pausa_base=http["pausa_base_s"]
        )
    except ErrorHTTP as e:
        # Sin datos publicados: OMIE aún no ha subido el día (404) o REData responde a ese tramo con un
        # 400 "Error Interno" persistente (no se arregla reintentando). Los fallos transitorios (403/429/5xx) siguen siendo ERROR.
        sin_datos = (fuente == "omie" and e.status == 404) or (
            fuente == "redata" and e.status == 400 and "interno" in str(e).lower())
        estado = "SIN_DATOS" if sin_datos else "ERROR"
        return _registro(fuente, objeto, ini, fin, estado, error=str(e))
    return _registro(fuente, objeto, ini, fin, "OK", intentos, _escribir(ruta, texto))


def ingerir_redata(cfg, raiz, inicio, fin, ids=None, sobrescribir=False,
                   descargar: Callable = descargar_texto, dormir: Callable = time.sleep) -> list[dict]:
    pausa = cfg["http"]["pausa_entre_peticiones_s"]["redata"]
    registros = []
    for w in cfg["redata"]["widgets"]:
        if ids and w["id"] not in ids:
            continue
        for ini, fi in trozos(inicio, fin, w["max_dias"]):
            url = redata.construir_url(w["categoria"], w["widget"], ini, fi, w["time_trunc"],
                                       cfg["redata"]["base_url"])
            ruta = ruta_redata(raiz, w["id"], w["time_trunc"], ini, fi)
            reg = _descargar_a_fichero("redata", w["id"], ini, fi, url, ruta,
                                       redata.validar_respuesta, cfg, sobrescribir, descargar)
            registros.append(reg)
            if reg["estado"] not in ("OMITIDO",):
                dormir(pausa)
    return registros


def ingerir_omie(cfg, raiz, inicio, fin, sobrescribir=False,
                 descargar: Callable = descargar_texto, dormir: Callable = time.sleep) -> list[dict]:
    pausa = cfg["http"]["pausa_entre_peticiones_s"]["omie"]
    registros = []
    for dia in dias(inicio, fin):
        reg = _descargar_a_fichero("omie", "marginalpdbc", dia, dia, omie.url_marginalpdbc(dia),
                                   ruta_omie(raiz, dia), omie.validar_fichero, cfg, sobrescribir, descargar)
        registros.append(reg)
        if reg["estado"] != "OMITIDO":
            dormir(pausa)
    return registros


def ingerir_openmeteo(cfg, raiz, inicio, fin, puntos=None, sobrescribir=False,
                      descargar: Callable = descargar_texto, dormir: Callable = time.sleep) -> list[dict]:
    pausa = cfg["http"]["pausa_entre_peticiones_s"]["openmeteo"]
    variables = cfg["openmeteo"]["variables"]
    validar = openmeteo.validador(variables)
    registros = []
    for p in cfg["openmeteo"]["puntos"]:
        if puntos and p["id"] not in puntos:
            continue
        for ini, fi in trozos(inicio, fin, cfg["openmeteo"]["max_dias"]):
            url = openmeteo.construir_url(p["lat"], p["lon"], ini, fi, variables)
            reg = _descargar_a_fichero("openmeteo", p["id"], ini, fi, url, ruta_meteo(raiz, p["id"], ini, fi),
                                       validar, cfg, sobrescribir, descargar)
            registros.append(reg)
            if reg["estado"] != "OMITIDO":
                dormir(pausa)
    return registros


def resumen(registros: list[dict]) -> dict:
    """Cuenta registros por estado, útil para imprimir al final de cada notebook."""
    cuenta: dict[str, int] = {}
    for r in registros:
        cuenta[r["estado"]] = cuenta.get(r["estado"], 0) + 1
    return cuenta
