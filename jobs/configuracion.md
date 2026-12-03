# Job de automatización (BLOQUE F)

Definido en `resources/job.yml` (8 tareas): `ingesta_redata`, `ingesta_omie`, `ingesta_openmeteo` (paralelo) → `bronze` → `silver` → `puerta_calidad` → `gold` → `verificacion`.

* **Dependencias**: gold solo corre si la puerta de calidad pasa.
* **Parámetros**: `modo`, `fecha_inicio`, `fecha_fin`; `run_id` = `{{job.run_id}}` enlaza logs y métricas.
* **Reintentos**: 2 en las ingestas (errores de red/WAF); no en silver/gold (un fallo de datos no se arregla reintentando).
* **Programación**: diaria 07:30 Europe/Madrid, en `PAUSED` para no consumir créditos.
* **Alertas**: correo en fallo (variable `email_alertas`, no se sube al repo) + alertas SQL de `sql/04`.

## Crear el job
**Con CLI:** `databricks bundle validate && databricks bundle deploy -t dev && databricks bundle run pipeline_electrico -t dev`.
**Sin CLI (UI):** Jobs → Create job → añade las 8 tareas apuntando a los notebooks, con las dependencias de arriba.

## Evidencias
1. Ejecución completa correcta (captura del grafo en verde y tiempos).
2. Ejecución con error: inyecta `scripts/inyectar_datos_malos.py`, lanza el job; falla `puerta_calidad`, gold no se ejecuta.
3. Monitorización: pestaña *Runs* + el aviso por correo o alerta SQL.
Nota: `databricks.yml` y `job.yml` no han podido validarse sin el CLI; si `validate` da error, crea el job por UI.
