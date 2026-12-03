# Resultados reales en Databricks Free Edition (3 dic 2026)

| Requisito | Resultado observado |
|---|---|
| Carga inicial | REData + OMIE + Open-Meteo (52 puntos). Silver: 11.418 filas REData y 2.159 OMIE en el primer MERGE |
| Segunda carga | Abril 2025 (`carga-incremental-4`): MERGE con 1.409 filas REData y 720 OMIE insertadas, 0 actualizadas |
| Idempotencia | Repetición (`carga-incremental-5`): todos los ficheros `OMITIDO`, sin nuevas versiones de MERGE |
| Calidad (>=2 reglas) | 20+ reglas en `quality.metricas_calidad` (rango, nulos, periodo, huecos de días...) |
| Fallo controlado | `carga-mala-1` (fecha 2999, periodo 99): la puerta falla (hueco de días + periodo inválido), fila en `quality.rechazos`; limpiado después |
| Seguridad (>=2) | GRANT/REVOKE por capa, vista restringida, row filter, máscara de columna, etiquetas (sql/03, todo OK) |
| Job con ejecución completa | `pipeline-sistema-electrico`, 8 tareas serverless, 3 min 35 s, correcta |
| Job con error | Fecha inválida: falla en ingesta, con reintento, tareas posteriores bloqueadas (RunExecutionError) |
| Monitorización | Historial de runs del job, `quality.ingest_log`, `quality.metricas_calidad`, consultas de alertas en sql/04 |
| Optimización | `silver.meteo_horaria` (112.368 filas): 6 ficheros -> 1 con liquid clustering; tiempos Q1 0,67 s -> 1,04 s y Q2 0,59 s -> 0,68 s: **sin mejora medible** porque la tabla pesa ~1 MB; el beneficio aparecería con tablas mucho mayores |

## Incidencias reales y decisiones
- REData: el widget de precios devuelve 400 "Error Interno" de forma persistente (se clasifica `SIN_DATOS`); un 502 transitorio en intercambios_francia quedó registrado como `ERROR`.
- Open-Meteo: la IP compartida de Databricks recibe HTTP 429; la carga de 52 puntos tardó ~50 min con reintentos.
- La puerta de calidad detectó huecos de fechas cuando la segunda carga saltaba a 2026: se cargó un tramo contiguo.
- Alertas SQL (sql/04) y carga histórica 2022-2026 completa: no ejecutadas por cuota/tiempo de Free Edition.
