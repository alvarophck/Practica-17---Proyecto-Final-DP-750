-- =====================================================================================
-- 02 · Consultas de análisis sobre la capa gold (preguntas de negocio)
-- =====================================================================================
USE CATALOG energia_es;

-- Q1. ¿Cuánto pesan las renovables en la generación, año a año?
SELECT year(mes) AS anio,
       ROUND(SUM(CASE WHEN tipo_energia = 'Renovable' THEN mwh END) / SUM(mwh) * 100, 1) AS pct_renovable,
       ROUND(SUM(mwh) / 1000000, 2) AS twh_totales
FROM gold.mart_mix_generacion_mensual
GROUP BY year(mes)
ORDER BY anio;

-- Q2. Mix por familia tecnológica en el último año completo disponible.
SELECT familia, ROUND(SUM(mwh) / 1000000, 2) AS twh,
       ROUND(SUM(mwh) / SUM(SUM(mwh)) OVER () * 100, 1) AS pct
FROM gold.mart_mix_generacion_mensual
WHERE mes >= add_months(trunc(current_date(), 'MM'), -12)
GROUP BY familia
ORDER BY twh DESC;

-- Q3. ¿Se abarata la electricidad cuando hay más renovables? (correlación diaria)
SELECT ROUND(corr(precio_medio_es, pct_renovable), 3) AS correlacion_precio_vs_pct_renovable,
       COUNT(*) AS dias
FROM gold.mart_precio_demanda_diario
WHERE precio_medio_es IS NOT NULL AND pct_renovable IS NOT NULL;

-- Q4. Días con precio cero o negativo: ¿cuándo ocurren y qué los explica?
SELECT date_format(fecha, 'yyyy-MM') AS mes,
       COUNT(*)                          AS dias_con_precio_no_positivo,
       ROUND(SUM(horas_precio_cero_o_negativo), 1) AS horas_totales,
       ROUND(AVG(pct_renovable) * 100, 1) AS pct_renovable_medio,
       SUM(CASE WHEN es_fin_de_semana THEN 1 ELSE 0 END) AS en_fin_de_semana
FROM gold.mart_eventos_precio_extremo
GROUP BY date_format(fecha, 'yyyy-MM')
ORDER BY mes;

-- Q5. ¿España importa o exporta? Saldo anual por frontera (positivo = importa).
SELECT year(mes) AS anio, frontera,
       ROUND(SUM(saldo_mwh) / 1000, 0) AS saldo_gwh,
       CASE WHEN SUM(saldo_mwh) > 0 THEN 'importador neto' ELSE 'exportador neto' END AS balance
FROM gold.mart_intercambios_mensual
GROUP BY year(mes), frontera
ORDER BY anio, frontera;

-- Q6. ¿Cuánto explica el viento la producción eólica? (correlación y un caso extremo)
SELECT ROUND(corr(viento_100m_medio_ms, eolica_mwh), 3) AS correlacion_viento_vs_eolica,
       ROUND(corr(radiacion_media_wm2, solar_fv_mwh), 3) AS correlacion_radiacion_vs_solar
FROM gold.mart_meteo_renovables_diario;

-- Q7. Demanda según la temperatura (tramos de 5 C): frío y calor disparan el consumo.
SELECT floor(temperatura_media_c / 5) * 5 AS tramo_temp_c,
       COUNT(*) AS dias,
       ROUND(AVG(demanda_mwh) / 1000, 1) AS demanda_media_gwh
FROM gold.mart_temperatura_demanda_diario
WHERE NOT es_fin_de_semana
GROUP BY floor(temperatura_media_c / 5) * 5
ORDER BY tramo_temp_c;

-- Q8. Los 10 días más caros del histórico y su contexto.
SELECT fecha, ROUND(precio_medio_es, 1) AS precio_medio, ROUND(precio_max_es, 1) AS precio_max,
       ROUND(pct_renovable * 100, 1) AS pct_renovable, ROUND(demanda_mwh / 1000, 1) AS demanda_gwh
FROM gold.mart_precio_demanda_diario
ORDER BY precio_medio_es DESC
LIMIT 10;
