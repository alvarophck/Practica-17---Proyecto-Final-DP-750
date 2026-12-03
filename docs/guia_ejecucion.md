# Guía de ejecución (orden exacto)

## 0 · Preparación (15 min)
1. Crea un workspace de Azure Databricks (Free Edition o prueba de 14 días) y activa cómputo **serverless**.
2. Conecta el repo: *Workspace → Create → Git folder* con la URL de tu GitHub (o importa la carpeta). Abre `notebooks/`.
3. Edita `config/fuentes.json` solo si cambias catálogo o fechas. Sin secretos.

## 1 · Estructura y conexiones (10 min)
1. Ejecuta `sql/01_catalogo_y_tablas.sql` (si no puedes crear catálogo, usa uno existente y cambia `energia_es`).
2. Ejecuta `notebooks/00_probar_conexiones.py`. Si algún host sale bloqueado → **Plan B**: en tu PC
   `python scripts/descarga_local.py --modo inicial --salida ./landing` y sube `./landing` al volumen
   `/Volumes/energia_es/landing/raw`; salta entonces los pasos de ingesta 2.1-2.3.

## 2 · Carga inicial (la más larga)
Con `modo = inicial` en cada notebook:
1. 2.1 `01_ingesta_redata` · 2.2 `02_ingesta_omie` · 2.3 `03_ingesta_openmeteo` (la última es la más lenta: 52 puntos; puedes acotar con `fecha_inicio` y relanzar por tramos, es idempotente).
2. `04_bronze_autoloader` → `05_silver_merge` → `06_puerta_calidad` → `07_gold_marts` → `08_verificacion`.
3. 📸 Capturas: recuentos por capa (08), historial `MERGE` v1.

## 3 · Segunda carga (incremental)
Lanza otra vez 01-08 con `modo = incremental` (reconsulta los últimos 7 días). Debe verse: filas insertadas = días nuevos, actualizadas ≈ 0, sin duplicados. 📸 `DESCRIBE HISTORY`, viaje en el tiempo (08, sección 5).

## 4 · Calidad con fallo controlado
1. `python scripts/inyectar_datos_malos.py --salida ./landing`; sube el fichero a `landing/raw/omie/marginalpdbc/`.
2. Ejecuta 04 → 05 → 06: la puerta **debe fallar** (📸 error). Consulta `quality.rechazos` y `quality.metricas_calidad` (📸).
3. Recupera: borra el fichero del volumen y ejecuta `DELETE FROM energia_es.quality.watermark WHERE tabla='omie_precios'`
   solo si quieres reprocesar; las filas malas nunca llegaron a silver.

## 5 · Seguridad
Ejecuta `sql/03_seguridad.sql` por bloques y captura los `SHOW GRANTS`, la vista, el filtro de filas y la máscara (con y sin ser admin si puedes) y el linaje.

## 6 · Automatización
Sigue `jobs/configuracion.md`: ejecución completa correcta, ejecución con fallo (dato malo) y vista de monitorización/alerta.

## 7 · Optimización
Ejecuta `09_optimizacion.py`. Captura tiempos antes/después y el Query Profile de Q1.

## 8 · Dashboard y alertas
Crea el dashboard con las consultas de `sql/04_alertas_dashboard.sql` y una alerta.

## Costes
Todo en serverless; apaga el warehouse al terminar y no dejes el job programado (`PAUSED` por defecto).
