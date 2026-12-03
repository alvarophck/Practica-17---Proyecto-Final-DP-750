import pytest

from electrico.delta_utils import construir_merge

COLS = ["widget_id", "serie", "ts", "valor", "_ingest_ts"]


def test_merge_actualiza_solo_si_cambia_el_valor_y_inserta_lo_nuevo():
    sql = construir_merge("s.t", "origen", ["widget_id", "serie", "ts"], COLS, ["valor"])
    assert "ON t.widget_id <=> s.widget_id AND t.serie <=> s.serie AND t.ts <=> s.ts" in sql
    assert "WHEN MATCHED AND (NOT (t.valor <=> s.valor)) THEN UPDATE SET" in sql
    assert "t.valor = s.valor" in sql and "t._ingest_ts = s._ingest_ts" in sql
    assert "t.widget_id = s.widget_id" not in sql  # las claves no se actualizan
    assert "WHEN NOT MATCHED THEN INSERT (widget_id, serie, ts, valor, _ingest_ts)" in sql


def test_merge_rechaza_columnas_inexistentes():
    with pytest.raises(ValueError, match="no presentes"):
        construir_merge("s.t", "o", ["clave_que_no_existe"], COLS, ["valor"])
