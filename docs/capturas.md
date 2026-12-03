# Checklist de capturas (nombre de fichero sugerido → requisito del enunciado)

| # | Captura | Dónde |
|---|---|---|
| 01 | Catálogo/esquemas/volúmenes creados | Catalog Explorer |
| 02 | `00_probar_conexiones` con las tres fuentes OK | notebook 00 |
| 03 | Ficheros en el volumen landing | Catalog Explorer → volumen |
| 04 | Resumen de ingesta (OK/OMITIDO/ERROR) | notebooks 01-03 |
| 05 | Bronze con Auto Loader (recuentos) | notebook 04 |
| 06 | Silver: MERGE de **carga inicial** (insertadas) | notebooks 05 y 08 |
| 07 | Silver: MERGE de **segunda carga** (0 actualizadas) | notebook 08 |
| 08 | Time travel `VERSION AS OF` | notebook 08 §5 |
| 09 | Las 6 tablas gold y su contenido | notebook 08 / Catalog |
| 10 | Métricas de calidad (≥2 reglas) | `quality.metricas_calidad` |
| 11 | Puerta de calidad FALLANDO con el dato malo | notebook 06 |
| 12 | `quality.rechazos` con los registros rechazados | SQL |
| 13 | `SHOW GRANTS` + vista restringida | sql/03 |
| 14 | Row filter y máscara de columna | sql/03 |
| 15 | Linaje de un mart gold | Catalog Explorer → Lineage |
| 16 | Job: grafo de tareas | Jobs |
| 17 | Job: ejecución completa correcta | Jobs → Runs |
| 18 | Job: ejecución con error (y reintentos) | Jobs → Runs |
| 19 | Monitorización/alerta | Jobs / SQL Alerts |
| 20 | Optimización: tiempos antes/después | notebook 09 |
| 21 | Query Profile antes y después | Query history |
| 22 | Dashboard | AI/BI |
Sin tokens, claves ni correos visibles en ninguna captura.
