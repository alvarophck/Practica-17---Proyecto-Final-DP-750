-- =====================================================================================
-- 04 · Consultas para la "sala de control": dashboard AI/BI y alertas SQL
-- Cada consulta se guarda como un conjunto de datos del dashboard (un widget por consulta).
-- =====================================================================================
USE CATALOG energia_es;

-- [Widget 1 · KPI] Último día con datos: demanda, precio medio y % renovable
SELECT fecha, ROUND(demanda_mwh / 1000, 1) AS demanda_gwh, ROUND(precio_medio_es, 1) AS precio_medio_eur_mwh,
       ROUND(pct_renovable * 100, 1) AS pct_renovable
FROM gold.mart_precio_demanda_diario
WHERE demanda_mwh IS NOT NULL AND pct_renovable IS NOT NULL
ORDER BY fecha DESC LIMIT 1;

-- [Widget 2 · Líneas] Demanda y precio, últimos 90 días
SELECT fecha, demanda_mwh / 1000 AS demanda_gwh, precio_medio_es
FROM gold.mart_precio_demanda_diario
WHERE fecha >= date_sub(current_date(), 90)
ORDER BY fecha;

-- [Widget 3 · Barras apiladas] Mix de generación por familia, últimos 12 meses
SELECT mes, familia, SUM(mwh) / 1000 AS gwh
FROM gold.mart_mix_generacion_mensual
WHERE mes >= add_months(trunc(current_date(), 'MM'), -12)
GROUP BY mes, familia
ORDER BY mes;

-- [Widget 4 · Dispersión] Viento a 100 m frente a producción eólica diaria
SELECT viento_100m_medio_ms, eolica_mwh / 1000 AS eolica_gwh
FROM gold.mart_meteo_renovables_diario;

-- [Widget 5 · Barras] Días con precio <= 0 por mes
SELECT date_format(fecha, 'yyyy-MM') AS mes, COUNT(*) AS dias
FROM gold.mart_eventos_precio_extremo GROUP BY date_format(fecha, 'yyyy-MM') ORDER BY mes;

-- [Widget 6 · Barras] Saldo de intercambios por frontera, último año
SELECT frontera, SUM(saldo_mwh) / 1000 AS saldo_gwh
FROM gold.mart_intercambios_mensual
WHERE mes >= add_months(trunc(current_date(), 'MM'), -12)
GROUP BY frontera;

-- [Widget 7 · Tabla] Estado de la calidad en la última ejecución
SELECT tabla, regla, n_total, n_fallos, ROUND(n_fallos / GREATEST(n_total, 1) * 100, 3) AS pct_fallos
FROM quality.metricas_calidad
WHERE run_id = (SELECT run_id FROM quality.metricas_calidad ORDER BY medido_ts DESC LIMIT 1)
ORDER BY pct_fallos DESC;

-- =====================================================================================
-- ALERTAS SQL (Alertas → Nueva alerta; programar cada día tras el job)
-- La alerta se dispara cuando la columna `alerta` es mayor que 0.
-- =====================================================================================

-- Alerta A · Precio mayorista medio superior a 200 EUR/MWh el último día disponible
SELECT COUNT(*) AS alerta
FROM gold.mart_precio_demanda_diario
WHERE fecha = (SELECT MAX(fecha) FROM gold.mart_precio_demanda_diario) AND precio_medio_es > 200;

-- Alerta B · Datos atrasados: el último día de precios tiene más de 2 días de antigüedad
SELECT CASE WHEN datediff(current_date(), MAX(fecha)) > 2 THEN 1 ELSE 0 END AS alerta
FROM silver.omie_precios;

-- Alerta C · Hubo registros rechazados en la última ejecución
SELECT COUNT(*) AS alerta
FROM quality.rechazos
WHERE run_id = (SELECT run_id FROM quality.metricas_calidad ORDER BY medido_ts DESC LIMIT 1);
