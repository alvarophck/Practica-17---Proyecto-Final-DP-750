from datetime import date, datetime, timezone

import pytest

from conftest import MUESTRAS, leer
from electrico import omie
from electrico.http import ErrorHTTP


def fichero(ymd):
    return leer(MUESTRAS / "omie" / f"marginalpdbc_{ymd}.txt")


def test_url():
    assert omie.url_marginalpdbc("2025-01-01").endswith("marginalpdbc_20250101.1")


@pytest.mark.parametrize("ymd,n_esperado,resolucion", [
    ("20250101", 24, 60),    # día normal, horario
    ("20250330", 23, 60),    # cambio de hora de primavera
    ("20251026", 100, 15),   # cambio de hora de otoño, ya cuarto-horario
    ("20251101", 96, 15),    # día normal, cuarto-horario (cambio de esquema real)
])
def test_parsea_ficheros_reales_horarios_y_cuarto_horarios(ymd, n_esperado, resolucion):
    filas = omie.parsear(fichero(ymd))
    assert len(filas) == n_esperado
    assert omie.resolucion_minutos(len(filas)) == resolucion
    assert [f["periodo"] for f in filas] == list(range(1, n_esperado + 1))


def test_la_segunda_columna_es_el_precio_de_espana():
    # Verificado contra REData: a las 10:00 locales del 2025-01-01 el spot de España era 35.
    p11 = omie.parsear(fichero("20250101"))[10]
    assert (p11["periodo"], p11["precio_pt"], p11["precio_es"]) == (11, 50.01, 35.0)


def test_instante_utc_dia_normal():
    assert omie.instante_utc(date(2025, 1, 1), 11, 24) == datetime(2025, 1, 1, 9, 0, tzinfo=timezone.utc)


def test_instante_utc_dia_de_23_horas():
    # El 30/03/2025 a las 02:00 locales los relojes saltan a las 03:00: el periodo 3 es 03:00 CEST = 01:00Z.
    assert omie.instante_utc(date(2025, 3, 30), 3, 23) == datetime(2025, 3, 30, 1, 0, tzinfo=timezone.utc)
    assert omie.instante_utc(date(2025, 3, 30), 23, 23) == datetime(2025, 3, 30, 21, 0, tzinfo=timezone.utc)


def test_instante_utc_dia_de_100_cuartos():
    ultimo = omie.instante_utc(date(2025, 10, 26), 100, 100)
    assert ultimo == datetime(2025, 10, 26, 22, 45, tzinfo=timezone.utc)  # 23:45 CET


def test_linea_con_campos_de_menos_falla():
    with pytest.raises(omie.ErrorFormatoOmie):
        omie.parsear("MARGINALPDBC;\n2025;01;01;1;134.49;\n*\n")


def test_numero_de_periodos_imposible():
    with pytest.raises(omie.ErrorFormatoOmie):
        omie.resolucion_minutos(30)


def test_validar_fichero_rechaza_html_de_error():
    with pytest.raises(ErrorHTTP):
        omie.validar_fichero("<!DOCTYPE html><html>Página no encontrada</html>")
    omie.validar_fichero(fichero("20250101"))
