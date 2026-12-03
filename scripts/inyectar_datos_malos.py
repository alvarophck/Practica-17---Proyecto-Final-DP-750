"""Escribe en el volumen de landing un fichero OMIE corrupto para demostrar la puerta de calidad.

El fichero contiene filas válidas y filas incoherentes (fecha en el año 2999, precio absurdo, periodo 99).
Con el umbral por defecto, la ejecución del pipeline debe FALLAR en la tarea 'puerta_calidad'
y las filas malas quedan en quality.rechazos.

Uso (en tu ordenador, después sube el fichero al volumen) o pega la ruta del volumen si la montas:
  python scripts/inyectar_datos_malos.py --salida ./landing
Para revertir: borra el fichero del volumen y vuelve a lanzar con la marca de agua intacta
(o usa DELETE sobre silver para el día afectado; la guía lo explica).
"""
import argparse
import os

NOMBRE = "omie/marginalpdbc/marginalpdbc_29990101.txt"


def contenido() -> str:
    filas = ["MARGINALPDBC;"]
    for p in range(1, 25):                                  # 24 periodos "normales" pero con fecha imposible
        filas.append(f"2999;01;01;{p};{50 + p:.2f};{50 + p:.2f};")
    filas.append("2999;01;01;99;10.00;10.00;")              # periodo inexistente
    filas.append("2999;01;01;5;99999.00;99999.00;")         # precio fuera de rango
    filas.append("*")
    return "\n".join(filas) + "\n"


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--salida", default="./landing")
    a = p.parse_args(argv)
    ruta = os.path.join(a.salida, NOMBRE)
    os.makedirs(os.path.dirname(ruta), exist_ok=True)
    with open(ruta, "w", encoding="utf-8") as f:
        f.write(contenido())
    print("Escrito", os.path.abspath(ruta))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
