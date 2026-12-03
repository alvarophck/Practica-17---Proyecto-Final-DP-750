-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 07 · Data marts (capa gold)
-- MAGIC Seis marts construidos desde silver. Gold es una capa **derivada y determinista**: se reconstruye
-- MAGIC completa desde silver (que ya es incremental), así que `CREATE OR REPLACE TABLE` es adecuado aquí
-- MAGIC y garantiza que gold nunca diverge de silver.

-- COMMAND ----------

USE CATALOG energia_es;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Mart 1 · Mix de generación mensual
-- MAGIC Pregunta de negocio: ¿cómo se reparte la generación por tecnología y cuánta es renovable?

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.mart_mix_generacion_mensual
COMMENT 'Generación mensual por tecnología (MWh) y su peso sobre el total del mes. dias_con_dato < dias del mes indica un mes incompleto.'
AS
WITH base AS (
  SELECT trunc(l.fecha, 'MM')   AS mes,
         l.serie                AS tecnologia,
         d.tipo_energia,
         d.familia,
         SUM(l.valor)           AS mwh,
         COUNT(DISTINCT l.fecha) AS dias_con_dato
  FROM silver.redata_serie_larga l
  JOIN silver.dim_tecnologia d ON l.serie = d.tecnologia
  WHERE l.widget_id = 'generacion' AND NOT d.es_total
  GROUP BY trunc(l.fecha, 'MM'), l.serie, d.tipo_energia, d.familia
)
SELECT mes, tecnologia, tipo_energia, familia, mwh, dias_con_dato,
       SUM(mwh) OVER (PARTITION BY mes)        AS mwh_total_mes,
       mwh / SUM(mwh) OVER (PARTITION BY mes)  AS pct_sobre_total
FROM base;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Mart 2 · Precio y demanda diarios
-- MAGIC Pregunta: ¿cómo se relacionan el precio mayorista, la demanda y el peso de las renovables?

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.mart_precio_demanda_diario
COMMENT 'Un registro por día: precio mayorista OMIE (media, mínimo, máximo), horas con precio <= 0, PVPC medio, demanda y % renovable.'
AS
WITH precio AS (
  SELECT fecha,
         AVG(precio_es)                                                     AS precio_medio_es,
         MIN(precio_es)                                                     AS precio_min_es,
         MAX(precio_es)                                                     AS precio_max_es,
         SUM(CASE WHEN precio_es <= 0 THEN resolucion_min ELSE 0 END) / 60.0 AS horas_precio_cero_o_negativo,
         MAX(resolucion_min)                                                AS resolucion_min
  FROM silver.omie_precios
  GROUP BY fecha
),
pvpc AS (
  SELECT fecha, AVG(valor) AS pvpc_medio
  FROM silver.redata_serie_larga
  WHERE widget_id = 'precios' AND serie = 'PVPC'
  GROUP BY fecha
),
demanda AS (
  SELECT fecha, SUM(valor) AS demanda_mwh
  FROM silver.redata_serie_larga
  WHERE widget_id = 'demanda' AND serie = 'Demanda'
  GROUP BY fecha
),
renovable AS (
  SELECT l.fecha,
         SUM(CASE WHEN d.tipo_energia = 'Renovable' THEN l.valor END) / SUM(l.valor) AS pct_renovable
  FROM silver.redata_serie_larga l
  JOIN silver.dim_tecnologia d ON l.serie = d.tecnologia
  WHERE l.widget_id = 'generacion' AND NOT d.es_total
  GROUP BY l.fecha
)
SELECT p.fecha, d.demanda_mwh, p.precio_medio_es, p.precio_min_es, p.precio_max_es,
       p.horas_precio_cero_o_negativo, v.pvpc_medio, r.pct_renovable, p.resolucion_min
FROM precio p
LEFT JOIN demanda   d ON p.fecha = d.fecha
LEFT JOIN pvpc      v ON p.fecha = v.fecha
LEFT JOIN renovable r ON p.fecha = r.fecha;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Mart 3 · Intercambios internacionales mensuales
-- MAGIC Pregunta: ¿España importa o exporta electricidad, y con qué país?

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.mart_intercambios_mensual
COMMENT 'Importación, exportación (negativa, como la publica REE) y saldo mensual por frontera, en MWh.'
AS
SELECT trunc(fecha, 'MM') AS mes,
       grupo              AS frontera,
       SUM(CASE WHEN serie = 'Importación' THEN valor END) AS importacion_mwh,
       SUM(CASE WHEN serie = 'Exportación' THEN valor END) AS exportacion_mwh,
       SUM(CASE WHEN serie = 'saldo'       THEN valor END) AS saldo_mwh,
       COUNT(DISTINCT fecha)                                AS dias_con_dato
FROM silver.redata_serie_larga
WHERE widget_id LIKE 'intercambios%'
GROUP BY trunc(fecha, 'MM'), grupo;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Mart 4 · Meteorología y renovables
-- MAGIC Pregunta: ¿cuánto explican el viento y el sol la producción eólica y solar?
-- MAGIC Se promedian los puntos del sistema peninsular, que es el que cubre REData por defecto.

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.mart_meteo_renovables_diario
COMMENT 'Por día: meteorología media peninsular (viento a 100 m, radiación, nubosidad) frente a generación eólica y solar fotovoltaica.'
AS
WITH meteo AS (
  SELECT to_date(from_utc_timestamp(m.ts, 'Europe/Madrid')) AS fecha,
         AVG(m.wind_speed_100m)     AS viento_100m_medio_ms,
         AVG(m.shortwave_radiation) AS radiacion_media_wm2,
         AVG(m.cloud_cover)         AS nubosidad_media_pct,
         AVG(m.temperature_2m)      AS temperatura_media_c,
         COUNT(DISTINCT m.punto_id) AS puntos_con_dato
  FROM silver.meteo_horaria m
  JOIN silver.dim_punto_meteo p ON m.punto_id = p.punto_id
  WHERE p.sistema = 'peninsular'
  GROUP BY to_date(from_utc_timestamp(m.ts, 'Europe/Madrid'))
),
gen AS (
  SELECT fecha,
         SUM(CASE WHEN serie = 'Eólica'             THEN valor END) AS eolica_mwh,
         SUM(CASE WHEN serie = 'Solar fotovoltaica' THEN valor END) AS solar_fv_mwh
  FROM silver.redata_serie_larga
  WHERE widget_id = 'generacion'
  GROUP BY fecha
)
SELECT m.fecha, m.viento_100m_medio_ms, m.radiacion_media_wm2, m.nubosidad_media_pct, m.puntos_con_dato,
       g.eolica_mwh, g.solar_fv_mwh
FROM meteo m
JOIN gen g ON m.fecha = g.fecha;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Mart 5 · Días con precio cero o negativo
-- MAGIC Pregunta: ¿cuándo y por qué se hunde el precio mayorista?

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.mart_eventos_precio_extremo
COMMENT 'Días con al menos un periodo de precio <= 0 EUR/MWh, con el contexto de renovables y demanda.'
AS
SELECT p.fecha,
       dayofweek(p.fecha) IN (1, 7)  AS es_fin_de_semana,
       p.precio_min_es,
       p.horas_precio_cero_o_negativo,
       p.pct_renovable,
       p.demanda_mwh,
       g.eolica_mwh,
       g.solar_fv_mwh
FROM gold.mart_precio_demanda_diario p
LEFT JOIN (
  SELECT fecha,
         SUM(CASE WHEN serie = 'Eólica'             THEN valor END) AS eolica_mwh,
         SUM(CASE WHEN serie = 'Solar fotovoltaica' THEN valor END) AS solar_fv_mwh
  FROM silver.redata_serie_larga WHERE widget_id = 'generacion' GROUP BY fecha
) g ON p.fecha = g.fecha
WHERE p.horas_precio_cero_o_negativo > 0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Mart 6 · Temperatura y demanda
-- MAGIC Pregunta: ¿cuánto sube la demanda con el frío y con el calor?
-- MAGIC Los grados-día miden cuánto se aleja la temperatura de la zona de confort (15 C / 22 C).

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.mart_temperatura_demanda_diario
COMMENT 'Por día: temperatura media peninsular, grados-día de calefacción y refrigeración, y demanda eléctrica.'
AS
SELECT t.fecha,
       t.temperatura_media_c,
       GREATEST(0.0, 15.0 - t.temperatura_media_c) AS grados_dia_calefaccion,
       GREATEST(0.0, t.temperatura_media_c - 22.0) AS grados_dia_refrigeracion,
       dayofweek(t.fecha) IN (1, 7)                AS es_fin_de_semana,
       d.demanda_mwh
FROM (
  SELECT to_date(from_utc_timestamp(m.ts, 'Europe/Madrid')) AS fecha, AVG(m.temperature_2m) AS temperatura_media_c
  FROM silver.meteo_horaria m
  JOIN silver.dim_punto_meteo p ON m.punto_id = p.punto_id
  WHERE p.sistema = 'peninsular'
  GROUP BY to_date(from_utc_timestamp(m.ts, 'Europe/Madrid'))
) t
JOIN (
  SELECT fecha, SUM(valor) AS demanda_mwh
  FROM silver.redata_serie_larga WHERE widget_id = 'demanda' AND serie = 'Demanda' GROUP BY fecha
) d ON t.fecha = d.fecha;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Comprobación rápida

-- COMMAND ----------

SELECT 'mart_mix_generacion_mensual' AS mart, COUNT(*) AS filas FROM gold.mart_mix_generacion_mensual
UNION ALL SELECT 'mart_precio_demanda_diario',      COUNT(*) FROM gold.mart_precio_demanda_diario
UNION ALL SELECT 'mart_intercambios_mensual',       COUNT(*) FROM gold.mart_intercambios_mensual
UNION ALL SELECT 'mart_meteo_renovables_diario',    COUNT(*) FROM gold.mart_meteo_renovables_diario
UNION ALL SELECT 'mart_eventos_precio_extremo',     COUNT(*) FROM gold.mart_eventos_precio_extremo
UNION ALL SELECT 'mart_temperatura_demanda_diario', COUNT(*) FROM gold.mart_temperatura_demanda_diario;
