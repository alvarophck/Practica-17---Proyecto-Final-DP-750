"""Esquemas (DDL de Spark) para leer el JSON crudo con from_json."""
from __future__ import annotations

_VALORES = "ARRAY<STRUCT<value:DOUBLE,percentage:DOUBLE,datetime:STRING>>"

# Los widgets de REData siguen JSON:API. La mayoría de series tienen `values`;
# el balance eléctrico las anida un nivel más abajo en `content`.
_ATRIBUTOS_CONTENT = f"STRUCT<title:STRING,type:STRING,composite:BOOLEAN,values:{_VALORES}>"
_ITEM_CONTENT = f"STRUCT<type:STRING,id:STRING,groupId:STRING,attributes:{_ATRIBUTOS_CONTENT}>"
_ATRIBUTOS = (
    f"STRUCT<title:STRING,type:STRING,magnitude:STRING,composite:BOOLEAN,"
    f"values:{_VALORES},content:ARRAY<{_ITEM_CONTENT}>>"
)
_ITEM_INCLUDED = f"STRUCT<type:STRING,id:STRING,groupId:STRING,attributes:{_ATRIBUTOS}>"
REDATA_DDL = f"STRUCT<data:STRUCT<type:STRING,id:STRING>,included:ARRAY<{_ITEM_INCLUDED}>>"

FORMATO_TS_REDATA = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"
FORMATO_TS_OPENMETEO = "yyyy-MM-dd'T'HH:mm"


def openmeteo_ddl(variables: list[str]) -> str:
    campos = ",".join(f"{v}:ARRAY<DOUBLE>" for v in variables)
    return f"STRUCT<latitude:DOUBLE,longitude:DOUBLE,elevation:DOUBLE,hourly:STRUCT<time:ARRAY<STRING>,{campos}>>"
