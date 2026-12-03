import json

import pytest

from conftest import FIXTURES, leer
from electrico import openmeteo
from electrico.config import cargar_config
from electrico.http import ErrorHTTP

VARS = cargar_config()["openmeteo"]["variables"]


def test_url_incluye_utc_y_variables():
    u = openmeteo.construir_url(40.4168, -3.7038, "2025-01-01", "2025-12-31", VARS)
    assert "latitude=40.4168" in u and "longitude=-3.7038" in u
    assert "timezone=UTC" in u and "start_date=2025-01-01" in u and "end_date=2025-12-31" in u
    assert "hourly=temperature_2m,relative_humidity_2m" in u


def test_respuesta_con_formato_correcto():
    openmeteo.validador(VARS)(leer(FIXTURES / "openmeteo_formato.json"))


def test_respuesta_sin_una_variable_pedida_falla():
    j = json.loads(leer(FIXTURES / "openmeteo_formato.json"))
    del j["hourly"]["wind_speed_100m"]
    with pytest.raises(ErrorHTTP, match="wind_speed_100m"):
        openmeteo.validador(VARS)(json.dumps(j))


def test_limite_de_peticiones_es_transitorio_y_otro_error_no():
    v = openmeteo.validador(VARS)
    with pytest.raises(ErrorHTTP) as e:
        v(json.dumps({"error": True, "reason": "Minutely API request limit exceeded"}))
    assert e.value.transitorio
    with pytest.raises(ErrorHTTP) as e:
        v(json.dumps({"error": True, "reason": "Latitude must be in range of -90 to 90"}))
    assert not e.value.transitorio


def test_hay_52_puntos_y_ids_unicos():
    puntos = cargar_config()["openmeteo"]["puntos"]
    assert len(puntos) == 52
    assert len({p["id"] for p in puntos}) == 52
    assert all(35 < p["lat"] < 44 or 27 < p["lat"] < 30 for p in puntos)
