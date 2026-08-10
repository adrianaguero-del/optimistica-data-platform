-- =====================================================================
-- OPTIMISTICA - REUBICACION DE LND Y STG A SUS SUBCARPETAS
--
-- Objetivo: alinear las rutas físicas con la arquitectura medallón.
--
--   ANTES                                     DESPUES
--   .../optimistica/colgapp..._lnd            .../optimistica/lnd/colgapp..._lnd
--   .../optimistica/colgapp..._stg            .../optimistica/stg/colgapp..._stg
--   .../optimistica/cleansed/colgapp...       (ya está bien)
--
-- Se recrean AMBAS VACIAS. Los datos actuales se descartan:
--   LND : ya tiene 0 registros
--   STG : 3.010 registros de prueba, anteriores o dudosos respecto de la
--         corrección del Date Format en GetMongo. Se repuebla con el
--         backfill desde Mongo.
--   [DECISION LIMITADA A DEV] En PROD, Bronze debe preservar la historia.
--
-- POR QUE HAY QUE RECREAR Y NO ALCANZA CON ALTER TABLE SET LOCATION
-- -----------------------------------------------------------------
-- En Iceberg los metadata.json y los manifests guardan RUTAS ABSOLUTAS a
-- cada archivo de datos. Cambiar el LOCATION deja la tabla apuntando a una
-- carpeta nueva con metadata que sigue referenciando la vieja.
-- A favor: las carpetas destino son nuevas y vacías, así que no hay
-- metadata residual (el problema que sí tiene Cleansed).
--
-- [CRITICO] NiFi DETENIDO durante todo el procedimiento.
-- PutIceberg escribe en LND; un commit a mitad de camino deja un snapshot
-- huérfano en la ruta vieja. Detener el process group
-- COLGAPP_OPTIMIZATION_QUEUE completo antes de empezar.
-- =====================================================================
 
 
-- =====================================================================
-- PARTE 1 - LANDING
-- Se hace primero: está vacía y es riesgo cero. Sirve para validar el
-- procedimiento antes de tocar STG.
-- =====================================================================
 
DROP TABLE IF EXISTS optimistica.colgappoptimizationqueue_lnd;
 
CREATE EXTERNAL TABLE `optimistica`.`colgappoptimizationqueue_lnd`(
  `_id`                                  string,
  `checked`                              boolean,
  `dwdate`                               string,
  `dwentitypk`                           string,
  `enddate`                              string,
  `host`                                 string,
  `lastoptimizationusermongoid`          string,
  `operationtype`                        string,
  `round`                                string,
  `scenario_code`                        int,
  `scenario_context`                     string,
  `scenario_description`                 string,
  `scenario_horizonplanningdate`         string,
  `scenario_id`                          int,
  `scenario_name`                        string,
  `scenarioattached_comment`             string,
  `scenarioattached_horizonplanningdate` string,
  `scenarioattached_name`                string,
  `scenarioattached_publishdate`         string,
  `scenarioattached_published`           boolean,
  `scenarioattached_status`              string,
  `scope`                                string,
  `startdate`                            string,
  `status`                               string,
  `timespent`                            string
)
ROW FORMAT SERDE
  'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
STORED BY
  'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION
  'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/lnd/colgappoptimizationqueue_lnd'
TBLPROPERTIES (
  'format-version'                             = '2',
  'write.format.default'                       = 'parquet',
  'parquet.compression'                        = 'zstd',
  'write.parquet.compression-codec'            = 'zstd',
  'write.target-file-size-bytes'               = '134217728',
  'write.delete.mode'                          = 'merge-on-read',
  'write.merge.mode'                           = 'merge-on-read',
  'write.update.mode'                          = 'merge-on-read',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max'       = '7',
  -- AGREGADAS: la tabla anterior no tenía política de expiración y llegó a
  -- 25.852 snapshots porque NiFi commitea uno por FlowFile. Mismos valores
  -- que ya usa la tabla Cleansed.
  'history.expire.max-snapshot-age-ms'         = '604800000',
  'history.expire.min-snapshots-to-keep'       = '7'
);
 
SHOW CREATE TABLE optimistica.colgappoptimizationqueue_lnd;
 
 
-- =====================================================================
-- PARTE 2 - STAGING / BRONZE
-- =====================================================================
 
DROP TABLE IF EXISTS optimistica.colgappoptimizationqueue_stg;
 
CREATE EXTERNAL TABLE `optimistica`.`colgappoptimizationqueue_stg`(
  `_id`                                  string,
  `checked`                              boolean,
  `dwdate`                               string,
  `dwentitypk`                           string,
  `enddate`                              string,
  `host`                                 string,
  `lastoptimizationusermongoid`          string,
  `operationtype`                        string,
  `round`                                string,
  `scenario_code`                        int,
  `scenario_context`                     string,
  `scenario_description`                 string,
  `scenario_horizonplanningdate`         string,
  `scenario_id`                          int,
  `scenario_name`                        string,
  `scenarioattached_comment`             string,
  `scenarioattached_horizonplanningdate` string,
  `scenarioattached_name`                string,
  `scenarioattached_publishdate`         string,
  `scenarioattached_published`           boolean,
  `scenarioattached_status`              string,
  `scope`                                string,
  `startdate`                            string,
  `status`                               string,
  `timespent`                            string,
  `batch_id`                             timestamp
)
PARTITIONED BY SPEC (
  `batch_id`
)
ROW FORMAT SERDE
  'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
STORED BY
  'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION
  'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/stg/colgappoptimizationqueue_stg'
TBLPROPERTIES (
  'format-version'                             = '2',
  'write.format.default'                       = 'parquet',
  'parquet.compression'                        = 'zstd',
  'write.parquet.compression-codec'            = 'zstd',
  'write.target-file-size-bytes'               = '134217728',
  'write.delete.mode'                          = 'merge-on-read',
  'write.merge.mode'                           = 'merge-on-read',
  'write.update.mode'                          = 'merge-on-read',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max'       = '7',
  'history.expire.max-snapshot-age-ms'         = '604800000',
  'history.expire.min-snapshots-to-keep'       = '7'
);
 

CREATE EXTERNAL TABLE `optimistica`.`colgappoptimizationqueue` (
 
    -- ================================================================
    -- IDENTIFICACIÓN DEL DOCUMENTO
    -- ================================================================
    `_id` STRING
        COMMENT 'Clave del documento Mongo. Una fila Silver por _id',
 
    `round` STRING
        COMMENT 'Atributo recibido desde Mongo.',
 
    -- ================================================================
    -- ESCENARIO
    -- ================================================================
    `scenario_id` INT,
 
    `scenario_code` INT,
 
    `scenario_name` STRING,
 
    `scenario_context` STRING,
 
    `scenario_description` STRING,
 
    `scenario_horizonplanningdate_raw` STRING,
 
    -- ================================================================
    -- EJECUCIÓN: FECHAS Y DURACIONES
    -- ================================================================
    `startdate` TIMESTAMP
        COMMENT 'Fecha y hora de inicio informada por el origen',
 
    `enddate` TIMESTAMP
        COMMENT 'Fecha y hora de finalización informada por el origen',
 
    `timespent_raw` STRING
        COMMENT 'Duración original recibida desde Mongo, por ejemplo 00:03:28',
 
    `timespent_minutes` DECIMAL(18,6)
        COMMENT 'Duración informada por el solver convertida a minutos decimales',
 
    `duration_seconds` DECIMAL(18,3)
        COMMENT 'Duración calculada como enddate menos startdate, preservando milisegundos',
 
    -- ================================================================
    -- EJECUCIÓN: ATRIBUTOS
    -- ================================================================
    `host` STRING
        COMMENT 'Host informado por el solver',
 
    `status` STRING
        COMMENT 'Resultado informado por el solver',
 
    `scope` STRING
        COMMENT 'Alcance de la ejecución; puede estar ausente en parte del histórico',
 
    `operationtype` STRING,
 
    `checked` BOOLEAN,
 
    `lastoptimizationusermongoid` STRING
        COMMENT 'Identificador Mongo del último usuario de optimización',
 
    -- ================================================================
    -- ESCENARIO ADJUNTO
    -- ================================================================
    `scenarioattached_name` STRING,
 
    `scenarioattached_comment` STRING,
 
    `scenarioattached_horizonplanningdate` TIMESTAMP
        COMMENT 'Fecha del horizonte de planificación del escenario adjunto',
 
    `scenarioattached_publishdate` TIMESTAMP,
 
    `scenarioattached_published` BOOLEAN,
 
    `scenarioattached_status` STRING
        COMMENT 'Estado operativo del escenario adjunto',
 
    -- ================================================================
    -- METADATOS TÉCNICOS DEL DOCUMENTO
    -- ================================================================
    `dwentitypk` STRING
        COMMENT 'Identificador técnico asignado al registro durante la carga DW',
 
    `dwdate` TIMESTAMP
        COMMENT 'Fecha técnica asociada al documento Mongo',
 
    -- ================================================================
    -- TRAZABILIDAD DEL PIPELINE
    -- ================================================================
    `batch_id` TIMESTAMP
        COMMENT 'Último batch de STG seleccionado para este _id; no forma parte de la clave Silver',
 
    `load_process_id` BIGINT
        COMMENT 'Identificador de ejecución del proceso STG a Silver',
 
    `silver_processed_at` TIMESTAMP
        COMMENT 'Fecha y hora de procesamiento de la fila Silver'
)
 
ROW FORMAT SERDE
    'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
 
STORED BY
    'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
 
LOCATION
    'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/cleansed/colgappoptimizationqueue'
 
TBLPROPERTIES (
    'format-version'                             = '2',
    'write.format.default'                       = 'parquet',
 
    'write.parquet.compression-codec'            = 'zstd',
    'parquet.compression'                        = 'zstd',
 
    'write.target-file-size-bytes'               = '134217728',
    'write.parquet.row-group-size-bytes'         = '134217728',
    'parquet.block.size'                         = '134217728',
 
    'write.delete.mode'                          = 'merge-on-read',
    'write.merge.mode'                           = 'merge-on-read',
    'write.update.mode'                          = 'merge-on-read',
    'write.distribution-mode'                    = 'hash',
 
    'history.expire.max-snapshot-age-ms'         = '604800000',
    'history.expire.min-snapshots-to-keep'       = '7',
 
    'write.metadata.previous-versions-max'       = '7',
    'write.metadata.delete-after-commit.enabled' = 'true'
);