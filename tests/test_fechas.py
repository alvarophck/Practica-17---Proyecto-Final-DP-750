from datetime import date

import pytest

from electrico.fechas import a_fecha, dias, trozos


def test_a_fecha_acepta_texto_con_hora():
    assert a_fecha("2025-01-31T23:59") == date(2025, 1, 31)


def test_trozos_cubre_el_rango_sin_solapes_ni_huecos():
    t = trozos("2025-01-01", "2025-03-15", 30)
    assert t[0] == (date(2025, 1, 1), date(2025, 1, 30))
    assert t[-1][1] == date(2025, 3, 15)
    for (_, fin), (ini, _) in zip(t, t[1:]):
        assert (ini - fin).days == 1


def test_trozos_un_dia():
    assert trozos("2025-05-05", "2025-05-05", 366) == [(date(2025, 5, 5), date(2025, 5, 5))]


def test_trozos_respeta_el_limite_de_366_dias_de_redata():
    t = trozos("2022-01-01", "2026-09-30", 366)
    assert all((fin - ini).days + 1 <= 366 for ini, fin in t)


def test_rango_invertido_falla_con_mensaje_claro():
    with pytest.raises(ValueError, match="anterior a inicio"):
        trozos("2025-02-01", "2025-01-01", 30)


def test_dias():
    assert len(list(dias("2025-01-01", "2025-01-10"))) == 10


def test_resolver_fechas_modo_diario_reconsulta_el_solape():
    from electrico.fechas import resolver_fechas

    hoy = date(2026, 12, 3)
    assert resolver_fechas("auto", "hoy", 7, hoy=hoy) == (date(2026, 11, 26), date(2026, 12, 3))
    assert resolver_fechas("", "", 7, hoy=hoy) == (date(2026, 11, 26), date(2026, 12, 3))


def test_resolver_fechas_explicitas_y_error_controlado():
    from electrico.fechas import resolver_fechas

    assert resolver_fechas("2022-01-01", "2026-09-30", 7) == (date(2022, 1, 1), date(2026, 9, 30))
    with pytest.raises(ValueError, match="anterior a fecha_inicio"):
        resolver_fechas("2026-12-31", "2026-01-01", 7)


def test_rango_por_modo():
    from electrico.config import cargar_config
    from electrico.fechas import rango_por_modo

    cfg = cargar_config()
    assert rango_por_modo(cfg, "inicial") == (date(2022, 1, 1), date(2026, 9, 30))
    assert rango_por_modo(cfg, "incremental", hoy=date(2026, 12, 3)) == (date(2026, 11, 26), date(2026, 12, 3))
    assert rango_por_modo(cfg, "inicial", "2025-01-01", "2025-01-31") == (date(2025, 1, 1), date(2025, 1, 31))
    with pytest.raises(ValueError, match="Modo desconocido"):
        rango_por_modo(cfg, "otro")
    with pytest.raises(ValueError, match="anterior a fecha_inicio"):
        rango_por_modo(cfg, "incremental", "2026-12-31", "2026-01-01")
