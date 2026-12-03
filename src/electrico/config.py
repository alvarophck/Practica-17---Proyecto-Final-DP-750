"""Carga de la configuración del proyecto (config/fuentes.json)."""
from __future__ import annotations

import json
from pathlib import Path

RUTA_POR_DEFECTO = Path(__file__).resolve().parents[2] / "config" / "fuentes.json"


def cargar_config(ruta: str | Path | None = None) -> dict:
    """Lee la configuración. Sin argumentos usa config/fuentes.json del repositorio."""
    with open(ruta or RUTA_POR_DEFECTO, encoding="utf-8") as f:
        return json.load(f)


def widget_por_id(cfg: dict, widget_id: str) -> dict:
    for w in cfg["redata"]["widgets"]:
        if w["id"] == widget_id:
            return w
    raise KeyError(f"Widget desconocido: {widget_id}")
