# Sistema eléctrico español en Azure Databricks

Miniproyecto DP-750 · Azure Databricks Data Engineer Associate

## 1. Portada

**Sistema eléctrico español en Azure Databricks**

Miniproyecto DP-750 · Azure Databricks Data Engineer Associate

Autor: Álvaro García-Quismondo Lizana

Repositorio: _(pega aquí la URL de tu GitHub)_

Fecha: _(completa)_


## 2. Objetivo del proyecto

Construir una plataforma de datos de tipo «centro de control» del sistema eléctrico español con Azure Databricks, usando exclusivamente datos públicos reales. Responde a preguntas como: ¿cuánto pesan las renovables en el mix?, ¿se abarata la electricidad cuando hay más renovables?, ¿cuándo y por qué el precio mayorista es cero o negativo?, ¿España importa o exporta?, ¿cuánto explican el viento y el sol la producción eólica y solar?, ¿cómo cambia la demanda con la temperatura?

Usuarios: analistas de mercado y de operación, que consumen la capa gold por SQL, dashboard y alertas.

Alcance: carga inicial 2022-01-01 → 2026-09-30 y cargas incrementales; con la configuración por defecto, del orden de 2-3 millones de filas en silver (la meteorología horaria de 52 puntos aporta unos 2,1 M). Es escalable cambiando fechas o puntos en `config/fuentes.json`.


## 3. Caso de uso y fuentes de datos

| Fuente | Contenido | Formato / acceso | Volumen aprox. |
|---|---|---|---|
| REData (REE) | Generación por tecnología (17 series), demanda, balance, intercambios con Francia, precios | API REST JSON, sin clave; límite 366 días por petición | ~0,5 M filas (formato largo) |
| OMIE | Precio marginal del mercado diario ES/PT, horario y cuarto-horario | Fichero de texto `marginalpdbc_AAAAMMDD.1`, descarga pública | ~0,2 M filas |
| Open-Meteo | 8 variables horarias (temperatura, humedad, precipitación, nubosidad, viento 10/100 m, radiación) en 52 puntos | API REST JSON, sin clave | ~2,1 M filas |

Particularidades reales que el pipeline gestiona: (1) REData tiene un WAF que devuelve a veces HTTP 403 con HTML → reintentos con espera exponencial; (2) OMIE cambió de 24 a 96 periodos por día (MTU de 15 minutos) y tiene días de 23/25 y 92/100 periodos por el cambio de hora → deriva de esquema real, validada con reglas; (3) los ficheros de OMIE devuelven 404 mientras el día no está publicado; (4) los datos meteorológicos se consolidan con unos días de retraso.

Licencias: datos de REE y OMIE de uso público citando la fuente; Open-Meteo gratuito para uso no comercial (CC BY 4.0). No hay datos personales.


## 4. Diagrama de arquitectura

![Arquitectura](arquitectura.png)

Landing (volúmenes de Unity Catalog) → bronze (Auto Loader) → silver (tipado, calidad, MERGE) → gold (6 data marts), con un esquema `quality` de control. Todo orquestado por un job de Lakeflow en cómputo serverless.


## 5. Modelo de datos

| Capa | Tabla | Contenido y clave |
|---|---|---|
| bronze | redata_raw, omie_raw, openmeteo_raw | Texto crudo + `source_file` e `ingest_ts`; sin transformar |
| silver | redata_serie_larga | Formato largo: widget, grupo, serie, ts, valor. Clave: widget_id+grupo+serie+ts. CLUSTER BY (widget_id, fecha) |
| silver | omie_precios | Precio ES/PT por periodo, con `ts_utc`, resolución y nº de periodos del día. Clave: fecha+periodo |
| silver | meteo_horaria | 8 variables por punto y hora (UTC). Clave: punto_id+ts |
| silver | dim_punto_meteo, dim_tecnologia | Dimensiones: 52 provincias; 17 tecnologías con familia y tipo de energía |
| gold | mart_mix_generacion_mensual | Generación mensual por tecnología, familia y % sobre el total |
| gold | mart_precio_demanda_diario | Demanda, precio medio/mín/máx y % renovable por día |
| gold | mart_intercambios_mensual | Importación, exportación y saldo por frontera |
| gold | mart_meteo_renovables_diario | Meteorología media diaria frente a producción eólica y solar |
| gold | mart_eventos_precio_extremo | Días con precio ≤ 0 y su contexto |
| gold | mart_temperatura_demanda_diario | Temperatura media frente a demanda |
| quality | rechazos, metricas_calidad, ingest_log, watermark, benchmark | Control, auditoría y evidencias |

Modelo: esquema en estrella simplificado. Los marts de gold son los «hechos» agregados y las dimensiones están en silver. DDL completo en `sql/01_catalogo_y_tablas.sql`.


## 6. Bloques de la certificación DP-750 cubiertos

| Bloque | Qué se hace | Dónde |
|---|---|---|
| A · Catálogo y gobierno | Catálogo, 5 esquemas, volúmenes gestionados, comentarios y etiquetas | sql/01, sql/03 |
| B · Seguridad | GRANT/REVOKE por capa, vista restringida, row filter, máscara de columna, linaje | sql/03 |
| C · Ingesta | Descarga con reintentos, idempotente; Auto Loader (cloudFiles, availableNow) | notebooks 01-04, src/ |
| D · Transformación | Limpieza, tipado, deduplicación, MERGE incremental, marts gold | notebooks 05, 07 |
| E · Calidad | Motor de reglas, rechazos, métricas, puerta de calidad, coherencia entre registros | src/electrico/calidad.py, notebook 06 |
| F · Automatización | Job de 8 tareas con dependencias, parámetros, reintentos, alertas (Asset Bundle) | resources/job.yml |
| G · Optimización | Liquid clustering + OPTIMIZE medido antes/después | notebook 09 |
| H · Consumo y monitorización | Dashboard AI/BI y alertas SQL | sql/04 |


## 7. Fragmentos de código relevantes

**MERGE incremental con claves null-safe** (solo actualiza si algún valor cambió, de modo que reconsultar días ya cargados no reescribe nada):

```
    on = " AND ".join(f"t.{k} <=> s.{k}" for k in claves)
    cambio = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in comparar)
    sets = ", ".join(f"t.{c} = s.{c}" for c in columnas if c not in claves)
    cols = ", ".join(columnas)
    vals = ", ".join(f"s.{c}" for c in columnas)
    return (
        f"MERGE INTO {destino} AS t\n"
        f"USING {origen} AS s\n"
        f"ON {on}\n"
        f"WHEN MATCHED AND ({cambio}) THEN UPDATE SET {sets}\n"
        f"WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})"
```

**Reglas de calidad declarativas** (cada regla es una condición SQL; el nulo cuenta como fallo):

```
REGLAS_OMIE_DOMINIO = [
    Regla("precio_es_en_rango", "precio_es BETWEEN -500 AND 4000",
          "Precio de España dentro de los límites del mercado (-500 a 4000 EUR/MWh)"),
    Regla("n_periodos_valido", "n_periodos IN (23, 24, 25, 92, 96, 100)",
          "El día tiene un número de periodos posible (horario o cuarto-horario, con cambio de hora)"),
    Regla("periodo_dentro_del_dia", "periodo <= n_periodos", "El periodo no excede los periodos del día"),
]
```

**Puerta de calidad** que hace fallar el job si alguna regla supera el umbral:

```
superan = m.where(F.col("pct_fallos") > UMBRAL).collect()
if superan:
    lista = ...  # resumen de reglas que fallan
    raise RuntimeError(f"Puerta de calidad NO superada (umbral {UMBRAL}%), run_id={RUN_ID}:\n{lista}\n"
                       f"Revisa quality.rechazos WHERE run_id = '{RUN_ID}'.")
```


## 8. Calidad, seguridad, automatización y optimización

**Calidad.** Más de 15 reglas (formato, rango, dominio) y dos comprobaciones entre registros: la suma de tecnologías debe igualar «Generación total» (tolerancia 0,5 %) y no puede haber huecos de días. Los registros inválidos van a `quality.rechazos` y nunca a silver; las métricas se guardan por ejecución; la puerta de calidad aborta el job si se supera el umbral (5 %). Además se concilian dos fuentes independientes: el precio spot de OMIE frente al de REData.

**Seguridad.** Mínimo privilegio por capa (analistas solo leen gold), vista con columnas restringidas, filtro de filas (quien no es admin solo ve puntos peninsulares), máscara de columna sobre el JSON de los rechazos, etiquetas de sensibilidad y linaje en Unity Catalog. No hay secretos en el repositorio: las fuentes son públicas y no requieren clave.

**Automatización.** Job con ingestas en paralelo → bronze → silver → puerta de calidad → gold → verificación; reintentos solo en las ingestas; parámetros `modo`/fechas; `run_id` del job enlaza logs y métricas; aviso por correo en fallo; programación diaria en pausa.

**Optimización.** Hipótesis: `silver.meteo_horaria` acumula ficheros pequeños y sin orden; el liquid clustering por (punto_id, ts) más OPTIMIZE reducirá lo leído en consultas selectivas pero no en barridos completos. Se mide con dos consultas (selectiva y completa), mediana de 3 ejecuciones, más el Query Profile. Resultado real (112.368 filas, 52 puntos): la tabla pasó de 6 ficheros a 1 y quedó con clustering por (punto_id, ts), pero los tiempos no mejoraron: Q1 selectiva 0,67 s → 1,04 s y Q2 completa 0,59 s → 0,68 s. Es un resultado válido: la tabla pesa solo ~1 MB, así que no hay datos suficientes que saltarse y el coste fijo domina; el clustering solo compensaría con tablas mucho mayores.


## 9. Capturas de evidencia

**Carga inicial** (enero a marzo de 2025). Las ocho tareas del pipeline en el cuaderno de orquestación terminan en `Succeeded`; el resto de celdas del cuaderno muestran las cargas posteriores, la repetición idempotente y el fallo controlado de calidad.

![Cuaderno de orquestación: carga inicial y tareas](capturas/01_cuaderno_cargas.png)

**Segunda carga e idempotencia** (resultados del cuaderno, `quality.ingest_log` y el historial de MERGE de silver):

| Ejecución | Resultado |
|---|---|
| `carga-incremental-4` (abril 2025) | MERGE: 1.409 filas REData y 720 OMIE insertadas, 0 actualizadas |
| `carga-incremental-5` (mismas fechas) | Todos los ficheros `OMITIDO`; sin nuevas versiones de MERGE |

**Calidad y fallo controlado.** Con un fichero OMIE de fecha 2999 y periodo 99 la puerta de calidad aborta (`carga-mala-1`): regla de huecos de días y periodo fuera de rango. El registro rechazado queda en `quality.rechazos`, con el JSON protegido por una máscara de columna (etiquetas `capa:control`, `sensibilidad:interna`).

![Tabla quality.rechazos con máscara de columna y etiquetas](capturas/07_quality_rechazos.png)

**Job y monitorización.** El job `pipeline-sistema-electrico` (8 tareas serverless) tiene una ejecución correcta de 3 min 34 s y otra con error provocado (fecha inválida): falla en las tres ingestas tras reintentar y el resto de tareas quedan bloqueadas.

![Historial de ejecuciones del job](capturas/02_job_ejecuciones.png)

![Ejecución correcta: grafo de las 8 tareas](capturas/03_job_ejecucion_correcta.png)

![Ejecución con error: reintentos y tareas bloqueadas](capturas/04_job_ejecucion_con_error.png)

**Seguridad.** Se ejecutó `sql/03_seguridad.sql` completo: `SHOW GRANTS` sobre gold (SELECT y USE SCHEMA), quality sin privilegios, `dim_tecnologia` sin privilegios tras el REVOKE, vista restringida, filtro de filas, máscara de columna y etiquetas.

**Optimización.** Tiempos antes y después en `quality.benchmark` (ver sección 8).

**Dashboard** «Sala de control» (AI/BI, publicado):

![Dashboard, parte superior](capturas/05_dashboard_arriba.png)

![Dashboard, parte inferior](capturas/06_dashboard_abajo.png)


## 10. Problemas encontrados y soluciones

| Problema | Solución |
|---|---|
| El WAF de REData devolvía HTTP 403 con HTML de forma intermitente | Detección del HTML del WAF y reintentos con espera exponencial; un 400 se trata como error permanente |
| OMIE cambió de 24 a 96 periodos por día y hay días de 23/25 periodos | Validación del nº de periodos por día y cálculo de la marca de tiempo UTC y la resolución; el esquema acepta ambos formatos |
| Los ficheros de OMIE aún no publicados devuelven 404 en HTML | Validador de contenido: un 404/HTML no se guarda como dato; se registra SIN_DATOS |
| Reconsultar días ya cargados podía duplicar o reescribir datos | MERGE con claves null-safe que actualiza solo si hay cambios reales; marca de agua por tabla |
| Modo ANSI de Spark: casts que fallan en vez de dar nulo | try_cast / try_to_timestamp para que los datos malos vayan a rechazos en lugar de romper el job |
| Diferencias de zona horaria al comparar marcas de tiempo | Sesión en UTC y comparaciones por época en las pruebas |
| Datos meteorológicos recientes aún no consolidados | Parámetro `retraso_dias` en la configuración |

Problemas encontrados al ejecutarlo en el workspace de Free Edition:

| Problema | Solución |
|---|---|
| El widget de precios de REData devuelve 400 «Error Interno» de forma persistente | Se clasifica como `SIN_DATOS` (no se arregla reintentando); el precio se toma de OMIE |
| 502 transitorio en el widget de intercambios con Francia | Queda registrado como `ERROR` en `quality.ingest_log` (evidencia del caso de error) y se reintenta en la siguiente carga |
| Open-Meteo responde HTTP 429 a la IP compartida de Databricks | Reintentos con espera; la carga de 52 puntos tardó ~50 min. Se evita repetirla y los ficheros ya descargados se omiten |
| La segunda carga saltaba a 2026 y la puerta de calidad la rechazó por 604 días sin datos | Comportamiento correcto de la regla de huecos; se cargó un tramo contiguo (abril 2025) |
| Límites de Free Edition (solo serverless, cuota) | Alertas SQL y carga histórica 2022-2026 completa no ejecutadas |


## 11. Conclusiones

Se ha construido un pipeline medallón completo, idempotente e incremental sobre datos reales, con calidad medible, gobierno en Unity Catalog, automatización y optimización medida. Los puntos fuertes son la reproducibilidad (79 pruebas automáticas, muestras reales en el repo) y que los fallos de datos se detectan y aíslan en lugar de propagarse.

Limitaciones: Free Edition limita el cómputo y la red; la meteorología se obtiene por punto provincial y no por malla; las fuentes pueden cambiar de formato. Mejoras: añadir más fronteras de REData, ingesta en streaming de precios en tiempo real, un modelo de predicción de demanda con MLflow y un dashboard con refresco programado.

Fuentes: Red Eléctrica de España (REData), OMIE, Open-Meteo.
