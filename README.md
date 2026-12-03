# Sistema eléctrico español en Azure Databricks (DP-750)

Plataforma de datos tipo "centro de control" sobre **datos públicos reales** del sistema eléctrico español:

| Fuente | Qué aporta | Acceso |
|---|---|---|
| **REData (Red Eléctrica de España)** | generación por tecnología, demanda, balance, intercambios internacionales, precios | API REST pública sin clave |
| **OMIE** | precio marginal del mercado diario (horario y, desde el cambio a 15 min, cuarto-horario) | ficheros de texto públicos |
| **Open-Meteo** | meteorología horaria en 52 puntos (una por provincia) con 8 variables | API REST pública sin clave |

Arquitectura medallón en Unity Catalog: `landing` (volúmenes) → `bronze` → `silver` → `gold` (+ `quality` de control).
Carga inicial 2022-01-01 → 2026-09-30 y cargas incrementales con `MERGE`. Con la configuración por defecto son del orden de **2-3 millones de filas** en silver (meteo ≈ 52 puntos × 24 h × ~1.700 días ≈ 2,1 M); se amplía cambiando fechas o puntos en `config/fuentes.json`.

## Estructura
```
config/fuentes.json     fuentes, fechas, puntos, umbrales (sin secretos)
src/electrico/          lógica reutilizable (descarga, parseo, calidad, MERGE) - probada con pytest
notebooks/              00 conexiones · 01-03 ingesta · 04 bronze · 05 silver · 06 puerta calidad · 07 gold · 08 verificación · 09 optimización
sql/                    01 tablas · 02 análisis · 03 seguridad · 04 dashboard y alertas
scripts/                descarga_local.py (plan B) · inyectar_datos_malos.py (demo de fallo)
resources/job.yml, databricks.yml   job y bundle (Databricks Asset Bundles)
jobs/configuracion.md   cómo crear/lanzar el job y qué capturar
data/sample/            muestras REALES (REData y OMIE) usadas en los tests
tests/                  78 tests (pytest + Spark local con Delta)
docs/                   guia_ejecucion.md · capturas.md · proyecto.md · proyecto.pdf · arquitectura.png
presentation/           dp750-project.pptx
```

## Cómo ejecutarlo
Sigue **`docs/guia_ejecucion.md`** (paso a paso, ~2 h incluyendo la carga inicial) y marca las capturas con **`docs/capturas.md`**.

## Tests locales
```
pip install -r requirements.txt   # pytest, pyspark (y delta-spark)
python -m pytest tests -q
```

## Fuentes y licencias
Datos de REE (REData) y OMIE de uso público con cita de la fuente; Open-Meteo gratuito para uso no comercial (cita CC BY 4.0). El repositorio no contiene claves, tokens ni datos personales.

## Qué está verificado y qué no
Verificado localmente: parsers con respuestas reales, calidad, MERGE incremental, marts gold (cálculo independiente). **No se ha podido probar sin tu workspace**: Auto Loader, `CLUSTER BY`, seguridad (row filter/máscara), job/bundle y la descarga de Open-Meteo en vivo. Los widgets de Portugal, Marruecos y Andorra están marcados `verificado: false` y se omiten por defecto.
