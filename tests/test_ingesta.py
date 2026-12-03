from electrico.config import cargar_config
from electrico.http import ErrorHTTP
from electrico.ingesta import ingerir_omie, ingerir_openmeteo, ingerir_redata, resumen

CFG = cargar_config()
SIN_PAUSA = dict(dormir=lambda s: None)


def descargador(respuestas):
    """Falso `descargar_texto`: devuelve texto o lanza ErrorHTTP según un callable(url)."""
    def f(url, validar=None, intentos=1, pausa_base=0):
        r = respuestas(url)
        if isinstance(r, Exception):
            raise r
        return r, 1
    return f


def test_redata_trocea_el_historico_y_escribe_los_ficheros(tmp_path):
    d = descargador(lambda url: '{"included": []}')
    regs = ingerir_redata(CFG, str(tmp_path), "2022-01-01", "2023-12-31", ids=["generacion"], descargar=d, **SIN_PAUSA)
    assert resumen(regs) == {"OK": 2}  # 731 días a nivel diario -> 2 tramos de <= 366
    assert len(list((tmp_path / "redata" / "generacion" / "day").glob("*.json"))) == 2


def test_relanzar_es_idempotente_y_sobrescribir_vuelve_a_descargar(tmp_path):
    d = descargador(lambda url: '{"included": []}')
    args = (CFG, str(tmp_path), "2025-01-01", "2025-01-31")
    ingerir_redata(*args, ids=["demanda"], descargar=d, **SIN_PAUSA)
    assert resumen(ingerir_redata(*args, ids=["demanda"], descargar=d, **SIN_PAUSA)) == {"OMITIDO": 1}
    assert resumen(ingerir_redata(*args, ids=["demanda"], sobrescribir=True, descargar=d, **SIN_PAUSA)) == {"OK": 1}


def test_un_error_se_registra_y_no_aborta_el_resto(tmp_path):
    def respuestas(url):
        if "demanda" in url:
            return ErrorHTTP("HTTP 400: fuera de rango", status=400)
        return '{"included": []}'

    regs = ingerir_redata(CFG, str(tmp_path), "2025-01-01", "2025-01-31",
                          ids=["demanda", "generacion"], descargar=descargador(respuestas), **SIN_PAUSA)
    estados = {r["objeto"]: r["estado"] for r in regs}
    assert estados == {"generacion": "OK", "demanda": "ERROR"}
    assert "fuera de rango" in next(r["error"] for r in regs if r["estado"] == "ERROR")


def test_redata_400_error_interno_es_sin_datos(tmp_path):
    def respuestas(url):
        return ErrorHTTP("REData devolvió error 400: Error Interno. Inténtelo de nuevo", status=400)

    regs = ingerir_redata(CFG, str(tmp_path), "2025-01-01", "2025-01-31", ids=["demanda"],
                          descargar=descargador(respuestas), **SIN_PAUSA)
    assert [r["estado"] for r in regs] == ["SIN_DATOS"]


def test_omie_404_es_sin_datos_y_no_error(tmp_path):
    def respuestas(url):
        return ErrorHTTP("HTTP 404", status=404) if "20250102" in url else "MARGINALPDBC;\n*\n"

    regs = ingerir_omie(CFG, str(tmp_path), "2025-01-01", "2025-01-03", descargar=descargador(respuestas), **SIN_PAUSA)
    assert [r["estado"] for r in regs] == ["OK", "SIN_DATOS", "OK"]


def test_openmeteo_una_peticion_por_punto_y_tramo(tmp_path):
    d = descargador(lambda url: "{}")
    regs = ingerir_openmeteo(CFG, str(tmp_path), "2025-01-01", "2025-12-31", puntos=["madrid", "sevilla"],
                             descargar=d, **SIN_PAUSA)
    assert {r["objeto"] for r in regs} == {"madrid", "sevilla"} and len(regs) == 2
    assert (tmp_path / "openmeteo" / "madrid" / "2025-01-01_2025-12-31.json").exists()
