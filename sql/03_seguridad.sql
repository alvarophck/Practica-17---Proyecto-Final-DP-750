-- =====================================================================================
-- 03 · Seguridad y gobierno con Unity Catalog (BLOQUE B)
-- Medidas aplicadas:  (1) GRANT/REVOKE por capa   (2) vista de columnas restringidas
--                     (3) filtro de filas         (4) máscara de columna
--                     (5) metadatos, etiquetas y propietario   (6) linaje
-- Los GRANT usan el grupo del sistema `account users` (todos los usuarios del workspace) porque en una
-- cuenta personal no se pueden crear grupos propios; en una organización real se sustituiría por
-- grupos como `analistas_energia` y `ingenieros_datos`.
-- =====================================================================================
USE CATALOG energia_es;

-- -------------------------------------------------------------------------------------
-- 1 · PRIVILEGIOS POR CAPA (principio de mínimo privilegio)
--     Analistas: solo leen gold.  Bronze, silver y quality quedan para quien opera el pipeline.
-- -------------------------------------------------------------------------------------
GRANT USE CATALOG ON CATALOG energia_es TO `account users`;
GRANT USE SCHEMA, SELECT ON SCHEMA energia_es.gold TO `account users`;

-- Nadie, salvo el propietario, ve la capa de calidad: contiene los registros rechazados completos.
REVOKE ALL PRIVILEGES ON SCHEMA energia_es.quality FROM `account users`;
REVOKE ALL PRIVILEGES ON SCHEMA energia_es.bronze  FROM `account users`;

-- Demostración de GRANT + REVOKE sobre una tabla concreta
GRANT SELECT ON TABLE energia_es.silver.dim_tecnologia TO `account users`;   -- catálogo de referencia, no sensible
REVOKE SELECT ON TABLE energia_es.silver.dim_tecnologia FROM `account users`;

-- -------------------------------------------------------------------------------------
-- 2 · VISTA CON COLUMNAS RESTRINGIDAS: los analistas ven precio y demanda, no los campos técnicos
-- -------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW gold.v_precio_demanda_publico
COMMENT 'Vista para analistas: solo columnas de negocio del mart precio/demanda.'
AS SELECT fecha, demanda_mwh, precio_medio_es, precio_min_es, precio_max_es, pct_renovable
   FROM gold.mart_precio_demanda_diario;

-- -------------------------------------------------------------------------------------
-- 3 · FILTRO DE FILAS: quien no es administrador solo ve los puntos del sistema peninsular
-- -------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION silver.filtro_sistema(sistema STRING)
RETURN is_member('admins') OR sistema = 'peninsular';

ALTER TABLE silver.dim_punto_meteo SET ROW FILTER silver.filtro_sistema ON (sistema);

-- -------------------------------------------------------------------------------------
-- 4 · MÁSCARA DE COLUMNA: el JSON completo de un registro rechazado solo lo ve un administrador
-- -------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION quality.mascara_registro(registro STRING)
RETURN CASE WHEN is_member('admins') THEN registro ELSE '*** restringido ***' END;

ALTER TABLE quality.rechazos ALTER COLUMN registro SET MASK quality.mascara_registro;

-- -------------------------------------------------------------------------------------
-- 5 · METADATOS: etiquetas y comentarios (los COMMENT de tablas y columnas están en 01_catalogo_y_tablas.sql)
-- -------------------------------------------------------------------------------------
ALTER SCHEMA gold   SET TAGS ('capa' = 'gold',   'sensibilidad' = 'publica',  'dominio' = 'energia');
ALTER SCHEMA silver SET TAGS ('capa' = 'silver', 'sensibilidad' = 'publica',  'dominio' = 'energia');
ALTER SCHEMA quality SET TAGS ('capa' = 'control', 'sensibilidad' = 'interna', 'dominio' = 'energia');

ALTER TABLE gold.mart_precio_demanda_diario SET TAGS ('fuente' = 'OMIE y REData (REE)', 'frecuencia' = 'diaria');
ALTER TABLE silver.meteo_horaria            SET TAGS ('fuente' = 'Open-Meteo (reanalisis)', 'frecuencia' = 'horaria');
ALTER TABLE gold.mart_precio_demanda_diario SET OWNER TO `account users`;   -- ejemplo; normalmente un grupo de ingeniería

-- -------------------------------------------------------------------------------------
-- VERIFICACIÓN (estas consultas son las que se capturan para el informe)
-- -------------------------------------------------------------------------------------
SHOW GRANTS ON SCHEMA energia_es.gold;
SHOW GRANTS ON SCHEMA energia_es.quality;
SHOW GRANTS ON TABLE energia_es.silver.dim_tecnologia;                  -- vacío tras el REVOKE
DESCRIBE EXTENDED gold.mart_precio_demanda_diario;                      -- propietario, etiquetas, comentario
SELECT current_user() AS identidad, is_member('admins') AS es_administrador;

-- Con la identidad administradora: ve los 52 puntos y el registro completo.
-- Con otra identidad sin el grupo `admins`: ve solo los puntos peninsulares y '*** restringido ***'.
SELECT sistema, COUNT(*) AS puntos_visibles FROM silver.dim_punto_meteo GROUP BY sistema ORDER BY sistema;
SELECT tabla_origen, reglas_fallidas, registro FROM quality.rechazos LIMIT 5;

-- Linaje: se consulta en Catalog Explorer → tabla gold.mart_meteo_renovables_diario → pestaña "Lineage".
-- Muestra que depende de silver.meteo_horaria, silver.dim_punto_meteo y silver.redata_serie_larga.
-- Por SQL (si el system table está habilitado):
SELECT source_table_full_name, target_table_full_name
FROM system.access.table_lineage
WHERE target_table_full_name LIKE 'energia_es.gold.%'
GROUP BY source_table_full_name, target_table_full_name
ORDER BY target_table_full_name;
