-- =====================================================================================
-- 01 · Catálogo, esquemas, volúmenes y tablas (BLOQUE A)
-- Ejecutar una vez, en un SQL warehouse o en un notebook SQL sobre cómputo serverless.
-- Si tu workspace no permite CREATE CATALOG (p. ej. algunas Free Edition), crea los
-- esquemas dentro del catálogo que ya tengas y cambia el nombre en USE CATALOG.
-- =====================================================================================

CREATE CATALOG IF NOT EXISTS energia_es
  COMMENT 'Observatorio del sistema eléctrico español: REData (REE), OMIE y Open-Meteo. Proyecto DP-750.';
USE CATALOG energia_es;

-- Convención: un esquema por capa del modelo Medallion + uno de aterrizaje + uno de calidad.
CREATE SCHEMA IF NOT EXISTS landing  COMMENT 'Ficheros crudos descargados de las APIs (volúmenes).';
CREATE SCHEMA IF NOT EXISTS bronze   COMMENT 'Datos tal como llegan, sin interpretar. Solo se añade trazabilidad.';
CREATE SCHEMA IF NOT EXISTS silver   COMMENT 'Datos tipados, validados y deduplicados. Carga incremental con MERGE.';
CREATE SCHEMA IF NOT EXISTS gold     COMMENT 'Data marts listos para análisis y para el dashboard.';
CREATE SCHEMA IF NOT EXISTS quality  COMMENT 'Registros rechazados, métricas de calidad, log de ingesta y benchmarks.';

-- Volúmenes MANAGED: Unity Catalog gestiona el almacenamiento y su ciclo de vida.
-- Se justifica porque los ficheros crudos son reproducibles (se pueden volver a descargar) y
-- no hay otros sistemas que necesiten leer esa ubicación. Un volumen EXTERNAL tendría sentido si
-- otro servicio (p. ej. Data Factory) escribiera en un contenedor de ADLS que ya existe.
CREATE VOLUME IF NOT EXISTS landing.raw         COMMENT 'Ficheros crudos: redata/, omie/ y openmeteo/.';
CREATE VOLUME IF NOT EXISTS landing.checkpoints COMMENT 'Checkpoints de Auto Loader (control de qué ficheros ya se leyeron).';

-- -------------------------------------------------------------------------------------
-- BRONZE: una fila por fichero (REData, Open-Meteo) o por línea (OMIE).
-- Todas las tablas son managed y Delta. Se conserva source_file e ingest_ts para trazabilidad.
-- -------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.redata_raw (
  widget_id   STRING    COMMENT 'Identificador del widget (generacion, demanda, balance, precios...)',
  raw_json    STRING    COMMENT 'Respuesta JSON:API completa, sin interpretar',
  source_file STRING    COMMENT 'Ruta del fichero en el volumen landing',
  ingest_ts   TIMESTAMP COMMENT 'Momento en que Auto Loader cargó el fichero'
) COMMENT 'REData en crudo: un registro por fichero descargado.';

CREATE TABLE IF NOT EXISTS bronze.omie_raw (
  linea       STRING    COMMENT 'Línea de texto del fichero marginalpdbc',
  source_file STRING    COMMENT 'Ruta del fichero en el volumen landing',
  ingest_ts   TIMESTAMP COMMENT 'Momento de carga'
) COMMENT 'OMIE en crudo: un registro por línea de fichero (incluye cabecera y línea final).';

CREATE TABLE IF NOT EXISTS bronze.openmeteo_raw (
  raw_json    STRING    COMMENT 'Respuesta JSON completa de Open-Meteo',
  source_file STRING    COMMENT 'Ruta del fichero (contiene el id del punto)',
  ingest_ts   TIMESTAMP COMMENT 'Momento de carga'
) COMMENT 'Open-Meteo en crudo: un registro por punto y tramo de fechas.';

-- -------------------------------------------------------------------------------------
-- SILVER: tablas cargadas con MERGE por su clave de negocio.
-- CLUSTER BY (liquid clustering) sustituye al particionado clásico: no hay que elegir
-- particiones que luego se queden mal dimensionadas.
-- -------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.redata_serie_larga (
  widget_id       STRING    COMMENT 'Widget de origen',
  grupo           STRING    COMMENT 'Agrupación publicada por REE (frontera, categoría del balance...). Vacío si no aplica',
  serie           STRING    COMMENT 'Nombre de la serie (tecnología, Demanda, Importación, PVPC...)',
  tipo            STRING    COMMENT 'Tipo según REE (Renovable, No-Renovable, import, export, saldo...)',
  ts              TIMESTAMP COMMENT 'Instante en UTC al que corresponde el valor',
  fecha           DATE      COMMENT 'Fecha local (Europe/Madrid) tal como la publica REE',
  valor           DOUBLE    COMMENT 'Valor: MWh en energía diaria, EUR/MWh en precios',
  porcentaje      DOUBLE    COMMENT 'Peso relativo de la serie dentro de su grupo, según REE',
  _fuente_archivo STRING    COMMENT 'Fichero del que procede el dato más reciente',
  _ingest_ts      TIMESTAMP COMMENT 'Momento de carga a bronze del dato más reciente'
) CLUSTER BY (widget_id, fecha)
  COMMENT 'Series de REData en formato largo. Clave: (widget_id, grupo, serie, ts).';

CREATE TABLE IF NOT EXISTS silver.omie_precios (
  fecha           DATE      COMMENT 'Día de mercado (Europe/Madrid)',
  periodo         INT       COMMENT 'Periodo dentro del día (1..24, 23 o 25 si es horario y 1..96, 92 o 100 si es cuarto-horario)',
  ts_utc          TIMESTAMP COMMENT 'Inicio del periodo en UTC',
  resolucion_min  INT       COMMENT '60 o 15 minutos. Cambia a 15 con la adaptación del mercado a MTU15',
  n_periodos      INT       COMMENT 'Periodos que tiene ese día (cambios de hora: 23/25 o 92/100)',
  precio_pt       DOUBLE    COMMENT 'Precio marginal Portugal (EUR/MWh)',
  precio_es       DOUBLE    COMMENT 'Precio marginal España (EUR/MWh)',
  _fuente_archivo STRING,
  _ingest_ts      TIMESTAMP
) CLUSTER BY (fecha)
  COMMENT 'Precio marginal del mercado diario ibérico (OMIE). Clave: (fecha, periodo).';

-- Se crea SIN clustering a propósito: el bloque G (09_optimizacion) mide el antes y el después.
CREATE TABLE IF NOT EXISTS silver.meteo_horaria (
  punto_id             STRING    COMMENT 'Identificador del punto (ver silver.dim_punto_meteo)',
  ts                   TIMESTAMP COMMENT 'Hora en UTC',
  temperature_2m       DOUBLE    COMMENT 'Temperatura a 2 m (C)',
  relative_humidity_2m DOUBLE    COMMENT 'Humedad relativa (%)',
  precipitation        DOUBLE    COMMENT 'Precipitación (mm)',
  cloud_cover          DOUBLE    COMMENT 'Nubosidad total (%)',
  wind_speed_10m       DOUBLE    COMMENT 'Viento a 10 m (m/s)',
  wind_speed_100m      DOUBLE    COMMENT 'Viento a 100 m (m/s), altura de buje de un aerogenerador',
  shortwave_radiation  DOUBLE    COMMENT 'Radiación de onda corta (W/m2)',
  direct_radiation     DOUBLE    COMMENT 'Radiación directa (W/m2)',
  lat_celda            DOUBLE    COMMENT 'Latitud de la celda del reanálisis usada',
  lon_celda            DOUBLE    COMMENT 'Longitud de la celda del reanálisis usada',
  _fuente_archivo      STRING,
  _ingest_ts           TIMESTAMP
) COMMENT 'Meteorología horaria por punto (reanálisis Open-Meteo). Clave: (punto_id, ts).';

CREATE TABLE IF NOT EXISTS silver.dim_punto_meteo (
  punto_id STRING COMMENT 'Identificador estable',
  nombre   STRING COMMENT 'Provincia o ciudad',
  lat      DOUBLE COMMENT 'Latitud solicitada',
  lon      DOUBLE COMMENT 'Longitud solicitada',
  sistema  STRING COMMENT 'Sistema eléctrico: peninsular, baleares, canarias, ceuta o melilla'
) COMMENT 'Dimensión de puntos meteorológicos (52 provincias). Se rellena desde config/fuentes.json.';

CREATE TABLE IF NOT EXISTS silver.dim_tecnologia (
  tecnologia  STRING  COMMENT 'Nombre tal como lo publica REData',
  tipo_energia STRING COMMENT 'Renovable, No-Renovable o Total',
  familia     STRING  COMMENT 'Agrupación para análisis (Eólica, Solar, Hidráulica...)',
  es_total    BOOLEAN COMMENT 'True para la fila Generación total, que no es una tecnología'
) COMMENT 'Clasificación de las 16 tecnologías de generación de REData.';

INSERT OVERWRITE silver.dim_tecnologia VALUES
  ('Hidráulica',             'Renovable',    'Hidráulica',             false),
  ('Eólica',                 'Renovable',    'Eólica',                 false),
  ('Solar fotovoltaica',     'Renovable',    'Solar',                  false),
  ('Solar térmica',          'Renovable',    'Solar',                  false),
  ('Hidroeólica',            'Renovable',    'Otras renovables',       false),
  ('Biocombustibles',        'Renovable',    'Otras renovables',       false),
  ('Otras renovables',       'Renovable',    'Otras renovables',       false),
  ('Residuos renovables',    'Renovable',    'Otras renovables',       false),
  ('Nuclear',                'No-Renovable', 'Nuclear',                false),
  ('Carbón',                 'No-Renovable', 'Térmica fósil',          false),
  ('Ciclo combinado',        'No-Renovable', 'Térmica fósil',          false),
  ('Motor combustión interna','No-Renovable','Térmica fósil',          false),
  ('Turbina de gas',         'No-Renovable', 'Térmica fósil',          false),
  ('Turbina de vapor',       'No-Renovable', 'Térmica fósil',          false),
  ('Cogeneración',           'No-Renovable', 'Cogeneración y residuos', false),
  ('Residuos no renovables', 'No-Renovable', 'Cogeneración y residuos', false),
  ('Generación total',       'Total',        'Total',                  true);

-- -------------------------------------------------------------------------------------
-- QUALITY
-- -------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS quality.rechazos (
  tabla_origen    STRING        COMMENT 'Tabla silver a la que iba destinado el registro',
  reglas_fallidas ARRAY<STRING> COMMENT 'Nombres de las reglas de calidad que incumple',
  registro        STRING        COMMENT 'El registro completo serializado como JSON',
  run_id          STRING        COMMENT 'Ejecución que lo rechazó',
  rechazado_ts    TIMESTAMP
) COMMENT 'Registros apartados por incumplir reglas de calidad. Nunca llegan a las tablas de consumo.';

CREATE TABLE IF NOT EXISTS quality.metricas_calidad (
  run_id      STRING,
  tabla       STRING,
  regla       STRING,
  descripcion STRING,
  n_total     BIGINT COMMENT 'Registros evaluados',
  n_fallos    BIGINT COMMENT 'Registros que incumplen la regla',
  medido_ts   TIMESTAMP
) COMMENT 'Una fila por regla y ejecución. Alimenta la puerta de calidad del job.';

CREATE TABLE IF NOT EXISTS quality.ingest_log (
  run_id    STRING,
  fuente    STRING COMMENT 'redata, omie u openmeteo',
  objeto    STRING COMMENT 'Widget, fichero o punto',
  inicio    DATE,
  fin       DATE,
  estado    STRING COMMENT 'OK, OMITIDO (ya existía), SIN_DATOS (OMIE 404) o ERROR',
  intentos  INT,
  bytes     BIGINT,
  error     STRING,
  log_ts    TIMESTAMP
) COMMENT 'Traza de cada descarga: permite saber qué falló y reintentar solo eso.';

CREATE TABLE IF NOT EXISTS quality.watermark (
  tabla             STRING    COMMENT 'Tabla silver cargada',
  ultimo_ingest_ts  TIMESTAMP COMMENT 'Mayor ingest_ts de bronze ya procesado: la siguiente carga solo lee lo posterior',
  actualizado_ts    TIMESTAMP
) COMMENT 'Marca de agua de la carga incremental bronze -> silver (una fila por ejecución y tabla).';

CREATE TABLE IF NOT EXISTS quality.benchmark (
  prueba      STRING COMMENT 'Consulta medida',
  fase        STRING COMMENT 'antes o despues',
  segundos    DOUBLE,
  filas_leidas BIGINT,
  notas       STRING,
  medido_ts   TIMESTAMP
) COMMENT 'Resultados del bloque G (optimización): tiempos antes y después.';
