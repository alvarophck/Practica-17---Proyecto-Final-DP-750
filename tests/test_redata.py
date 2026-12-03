import json

import pytest

from conftest import MUESTRAS, leer
from electrico import redata
from electrico.http import ErrorHTTP


def test_construir_url():
    u = redata.construir_url("generacion", "estructura-generacion", "2025-01-01", "2025-01-31", "day")
    assert u == ("https://apidatos.ree.es/es/datos/generacion/estructura-generacion"
                 "?start_date=2025-01-01T00:00&end_date=2025-01-31T23:59&time_trunc=day")


@pytest.mark.parametrize("fichero", sorted((MUESTRAS / "redata").glob("*.json")), ids=lambda p: p.name)
def test_las_muestras_reales_son_respuestas_validas(fichero):
    redata.validar_respuesta(leer(fichero))


def test_error_de_rango_de_la_api_es_permanente():
    texto = json.dumps({"errors": [{"status": "400", "title": "Error Interno",
                                    "description": "Petición fuera de rango. Límite a nivel diario: 366."}]})
    with pytest.raises(ErrorHTTP) as e:
        redata.validar_respuesta(texto)
    assert e.value.status == 400 and not e.value.transitorio and "366" in str(e.value)


def test_cuerpo_que_no_es_json_es_transitorio():
    with pytest.raises(ErrorHTTP) as e:
        redata.validar_respuesta("<html>no json</html>")
    assert e.value.transitorio
