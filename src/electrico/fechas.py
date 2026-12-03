"""Utilidades de fechas: troceado de rangos y conversión segura."""
from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Iterator


def a_fecha(valor) -> date:
    """Convierte str ISO ('2025-01-31' o con hora), date o datetime en date."""
    if isinstance(valor, datetime):
        return valor.date()
    if isinstance(valor, date):
        return valor
    return date.fromisoformat(str(valor)[:10])


def trozos(inicio, fin, max_dias: int) -> list[tuple[date, date]]:
    """Divide [inicio, fin] (ambos incluidos) en tramos de como máximo `max_dias` días.

    Las APIs públicas limitan el rango por petición (p. ej. REData: 366 días a
    nivel diario), así que la ingesta histórica se hace tramo a tramo.
    """
    ini, fi = a_fecha(inicio), a_fecha(fin)
    if fi < ini:
        raise ValueError(f"Rango inválido: fin ({fi}) anterior a inicio ({ini})")
    if max_dias < 1:
        raise ValueError("max_dias debe ser >= 1")
    resultado = []
    actual = ini
    while actual <= fi:
        tope = min(actual + timedelta(days=max_dias - 1), fi)
        resultado.append((actual, tope))
        actual = tope + timedelta(days=1)
    return resultado


def dias(inicio, fin) -> Iterator[date]:
    """Itera cada día de [inicio, fin] (ambos incluidos)."""
    for ini, fi in trozos(inicio, fin, 1):
        yield ini


def resolver_fechas(inicio, fin, solape_dias: int, hoy: date | None = None) -> tuple[date, date]:
    """Interpreta los parámetros de un job/notebook.

    - fin: 'hoy' o vacío -> hoy; si no, la fecha indicada.
    - inicio: 'auto' o vacío -> fin - solape_dias (reconsulta unos días para recoger revisiones);
      si no, la fecha indicada.
    Lanza ValueError si el rango es inválido: así un parámetro mal puesto falla pronto y con claridad.
    """
    hoy = hoy or date.today()
    texto_fin = (str(fin).strip().lower() if fin is not None else "")
    texto_ini = (str(inicio).strip().lower() if inicio is not None else "")
    fin_d = hoy if texto_fin in ("", "hoy") else a_fecha(fin)
    ini_d = fin_d - timedelta(days=solape_dias) if texto_ini in ("", "auto") else a_fecha(inicio)
    if fin_d < ini_d:
        raise ValueError(f"Rango inválido: fecha_fin ({fin_d}) es anterior a fecha_inicio ({ini_d})")
    return ini_d, fin_d


def rango_por_modo(cfg: dict, modo: str, inicio="", fin="", hoy: date | None = None) -> tuple[date, date]:
    """Rango de fechas según el modo de ejecución.

    - fechas explícitas (inicio y/o fin informados) -> mandan siempre;
    - modo 'inicial'     -> histórico completo definido en config (historico.inicio .. fin_carga_inicial);
    - modo 'incremental' -> los últimos `solape_dias` días hasta hoy (reconsulta para detectar revisiones).
    """
    h = cfg["historico"]
    if str(inicio).strip() or str(fin).strip():
        return resolver_fechas(inicio, fin, h["solape_dias"], hoy=hoy)
    if modo == "inicial":
        return a_fecha(h["inicio"]), a_fecha(h["fin_carga_inicial"])
    if modo == "incremental":
        return resolver_fechas("auto", "hoy", h["solape_dias"], hoy=hoy)
    raise ValueError(f"Modo desconocido: {modo!r} (use 'inicial' o 'incremental')")
