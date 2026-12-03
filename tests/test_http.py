import pytest

from electrico.http import ErrorHTTP, ErrorRed, descargar_texto, es_respuesta_waf

HTML_WAF = '<html><head><script src="/_Incapsula_Resource?SWJIYLWA=1"></script></head></html>'


def secuencia(*respuestas):
    """Crea un 'abrir' falso que devuelve las respuestas en orden (o lanza si es una excepción)."""
    pendientes = list(respuestas)

    def abrir(url, timeout):
        r = pendientes.pop(0)
        if isinstance(r, Exception):
            raise r
        return r

    return abrir


def test_detecta_pagina_del_cortafuegos():
    assert es_respuesta_waf(HTML_WAF)
    assert not es_respuesta_waf('{"included": []}')


def test_exito_a_la_primera():
    texto, n = descargar_texto("http://x", abrir=secuencia((200, '{"ok": 1}')), dormir=lambda s: None)
    assert (texto, n) == ('{"ok": 1}', 1)


def test_reintenta_ante_403_del_cortafuegos_y_acaba_funcionando():
    esperas = []
    abrir = secuencia((403, HTML_WAF), (403, HTML_WAF), (200, '{"ok": 1}'))
    texto, n = descargar_texto("http://x", abrir=abrir, dormir=esperas.append, pausa_base=2.0)
    assert n == 3
    assert len(esperas) == 2
    assert esperas[1] > esperas[0]  # espera creciente


def test_200_con_pagina_del_cortafuegos_tambien_se_reintenta():
    abrir = secuencia((200, HTML_WAF), (200, "bien"))
    assert descargar_texto("http://x", abrir=abrir, dormir=lambda s: None)[0] == "bien"


def test_400_no_se_reintenta():
    abrir = secuencia((400, '{"errors": [{"description": "fuera de rango"}]}'))
    with pytest.raises(ErrorHTTP) as e:
        descargar_texto("http://x", abrir=abrir, dormir=lambda s: None)
    assert e.value.status == 400 and not e.value.transitorio


def test_404_no_se_reintenta():
    with pytest.raises(ErrorHTTP) as e:
        descargar_texto("http://x", abrir=secuencia((404, "<html>no existe</html>")), dormir=lambda s: None)
    assert e.value.status == 404


def test_agota_intentos_y_marca_el_error_como_transitorio():
    abrir = secuencia(*[(403, HTML_WAF)] * 3)
    with pytest.raises(ErrorHTTP) as e:
        descargar_texto("http://x", abrir=abrir, intentos=3, dormir=lambda s: None)
    assert e.value.transitorio and "Agotados 3 intentos" in str(e.value)


def test_fallo_de_red_se_reintenta():
    abrir = secuencia(ErrorRed("timeout"), (200, "bien"))
    assert descargar_texto("http://x", abrir=abrir, dormir=lambda s: None)[1] == 2


def test_validador_no_transitorio_corta_sin_reintentar():
    def validar(texto):
        raise ErrorHTTP("formato raro", transitorio=False)

    with pytest.raises(ErrorHTTP, match="formato raro"):
        descargar_texto("http://x", validar=validar, abrir=secuencia((200, "x")), dormir=lambda s: None)
