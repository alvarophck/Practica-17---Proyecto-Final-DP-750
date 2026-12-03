"""Plan B: descarga las fuentes en tu ordenador para subirlas después al volumen de Databricks.

Úsalo si el workspace (Free Edition) no puede salir a Internet hacia las fuentes
(lo comprueba el notebook 00_probar_conexiones).

Ejemplos:
  python scripts/descarga_local.py --modo inicial --salida ./landing
  python scripts/descarga_local.py --modo incremental --salida ./landing --fuentes omie redata
Después sube el contenido de ./landing/ al volumen /Volumes/energia_es/landing/raw
(Catalog Explorer -> volumen -> Upload, o `databricks fs cp -r ./landing dbfs:/Volumes/energia_es/landing/raw`).
"""
import argparse
import os
import sys

RAIZ = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(RAIZ, "src"))

from electrico import ingesta  # noqa: E402
from electrico.config import cargar_config  # noqa: E402
from electrico.fechas import rango_por_modo  # noqa: E402


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--modo", choices=["inicial", "incremental"], default="incremental")
    p.add_argument("--inicio", default="", help="AAAA-MM-DD (opcional, manda sobre el modo)")
    p.add_argument("--fin", default="", help="AAAA-MM-DD (opcional)")
    p.add_argument("--salida", default="./landing")
    p.add_argument("--fuentes", nargs="+", choices=["redata", "omie", "openmeteo"],
                   default=["redata", "omie", "openmeteo"])
    a = p.parse_args(argv)

    cfg = cargar_config(os.path.join(RAIZ, "config", "fuentes.json"))
    ini, fin = rango_por_modo(cfg, a.modo, a.inicio, a.fin)
    print(f"Rango: {ini} .. {fin} -> {os.path.abspath(a.salida)}")
    hay_error = False
    for f in a.fuentes:
        fn = {"redata": ingesta.ingerir_redata, "omie": ingesta.ingerir_omie,
              "openmeteo": ingesta.ingerir_openmeteo}[f]
        fin_f = fin
        if f == "openmeteo":
            from datetime import timedelta
            fin_f = min(fin, ingesta.a_fecha("hoy") - timedelta(days=cfg["openmeteo"]["retraso_dias"]))
        regs = fn(cfg, a.salida, ini, fin_f)
        print(f"{f}: {ingesta.resumen(regs)}")
        hay_error |= any(r["estado"] == "ERROR" for r in regs)
    return 1 if hay_error else 0


if __name__ == "__main__":
    sys.exit(main())
