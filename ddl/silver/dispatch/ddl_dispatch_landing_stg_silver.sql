-- =============================================================================
-- PROYECTO OPTIMISTICA
-- Coleccion: ColDispatchs
-- Tarea 2: DDL Landing, Bronze/STG y Silver/Cleansed
--
-- Decisiones aplicadas:
--   * LND y STG conservan los 61 campos del origen como STRING.
--   * RouteStopInfo se conserva como JSON serializado en STRING.
--   * STG agrega batch_id TIMESTAMP y se particiona por batch_id.
--   * Silver tipa los campos y agrega trazabilidad tecnica.
--   * No se reutilizan dwdate ni dwentitypk porque no existen en el origen.
-- =============================================================================


-- =============================================================================
-- 1. LANDING
-- Grano: un documento Mongo por fila.
-- Uso: lote temporal de la ejecucion actual.
-- =============================================================================

CREATE EXTERNAL TABLE `optimistica`.`colgdispatchs_lnd` (
    `_id`                            STRING,
    `type`                           STRING,
    `parentid`                       STRING,
    `createdat`                      STRING,
    `lastmodified`                   STRING,
    `code`                           STRING,
    `terminal`                       STRING,
    `chargegiver`                    STRING,
    `center`                         STRING,
    `travelnumber`                   STRING,
    `dispatchnumber`                 STRING,
    `receivenumber`                  STRING,
    `sendnumber`                     STRING,
    `departuredate`                  STRING,
    `departuredateterminal`          STRING,
    `arrivaldate`                    STRING,
    `confirmeddeparturedateterminal` STRING,
    `confirmedarrivaldate`           STRING,
    `client`                         STRING,
    `customername`                   STRING,
    `customerapies`                  STRING,
    `productcode`                    STRING,
    `product`                        STRING,
    `shipmentid`                     STRING,
    `vehicle`                        STRING,
    `scenarioid`                     STRING,
    `volume`                         STRING,
    `originalvolume`                 STRING,
    `availabilityid`                 STRING,
    `terminalcontacttime`            STRING,
    `terminalloadtime`               STRING,
    `terminaltraveltime`             STRING,
    `shipmentvolume`                 STRING,
    `traveltoclienttime`             STRING,
    `clientcontacttime`              STRING,
    `clientlaboratorytime`           STRING,
    `clientloadtime`                 STRING,
    `clientunloadtime`               STRING,
    `departure`                      STRING,
    `quantityamount`                 STRING,
    `quantityunit`                   STRING,
    `opnumber`                       STRING,
    `traderepresentative`            STRING,
    `areadescription`                STRING,
    `businessunit`                   STRING,
    `action`                         STRING,
    `deleted`                        STRING,
    `rejected`                       STRING,
    `confirmed`                      STRING,
    `deviation`                      STRING,
    `fromdeviation`                  STRING,
    `imported`                       STRING,
    `integration`                    STRING,
    `user`                           STRING,
    `hassinergy`                     STRING,
    `hassinergymanual`               STRING,
    `dropsnumber`                    STRING,
    `interplant`                     STRING,
    `isgap`                          STRING,
    `traveltype`                     STRING,
    `routestopinfo`                  STRING
)
ROW FORMAT SERDE 'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
STORED BY 'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION 'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/lnd/colgdispatchs_lnd'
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



-- =============================================================================
-- 2. BRONZE / STG
-- Grano: captura de un documento Mongo por _id + batch_id.
-- batch_id identifica el lote procesado.
-- =============================================================================

CREATE EXTERNAL TABLE `optimistica`.`colgdispatchs_stg` (
    `_id`                            STRING,
    `type`                           STRING,
    `parentid`                       STRING,
    `createdat`                      STRING,
    `lastmodified`                   STRING,
    `code`                           STRING,
    `terminal`                       STRING,
    `chargegiver`                    STRING,
    `center`                         STRING,
    `travelnumber`                   STRING,
    `dispatchnumber`                 STRING,
    `receivenumber`                  STRING,
    `sendnumber`                     STRING,
    `departuredate`                  STRING,
    `departuredateterminal`          STRING,
    `arrivaldate`                    STRING,
    `confirmeddeparturedateterminal` STRING,
    `confirmedarrivaldate`           STRING,
    `client`                         STRING,
    `customername`                   STRING,
    `customerapies`                  STRING,
    `productcode`                    STRING,
    `product`                        STRING,
    `shipmentid`                     STRING,
    `vehicle`                        STRING,
    `scenarioid`                     STRING,
    `volume`                         STRING,
    `originalvolume`                 STRING,
    `availabilityid`                 STRING,
    `terminalcontacttime`            STRING,
    `terminalloadtime`               STRING,
    `terminaltraveltime`             STRING,
    `shipmentvolume`                 STRING,
    `traveltoclienttime`             STRING,
    `clientcontacttime`              STRING,
    `clientlaboratorytime`           STRING,
    `clientloadtime`                 STRING,
    `clientunloadtime`               STRING,
    `departure`                      STRING,
    `quantityamount`                 STRING,
    `quantityunit`                   STRING,
    `opnumber`                       STRING,
    `traderepresentative`            STRING,
    `areadescription`                STRING,
    `businessunit`                   STRING,
    `action`                         STRING,
    `deleted`                        STRING,
    `rejected`                       STRING,
    `confirmed`                      STRING,
    `deviation`                      STRING,
    `fromdeviation`                  STRING,
    `imported`                       STRING,
    `integration`                    STRING,
    `user`                           STRING,
    `hassinergy`                     STRING,
    `hassinergymanual`               STRING,
    `dropsnumber`                    STRING,
    `interplant`                     STRING,
    `isgap`                          STRING,
    `traveltype`                     STRING,
    `routestopinfo`                  STRING,
    `batch_id`                       TIMESTAMP
)
PARTITIONED BY SPEC (`batch_id`)
ROW FORMAT SERDE 'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
STORED BY 'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION 'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/stg/colgdispatchs_stg'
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


-- =============================================================================
-- 3. SILVER / CLEANSED
-- Grano: una fila por _id.
-- El tipado y las validaciones se realizan en el job STG -> Silver.
-- =============================================================================

CREATE EXTERNAL TABLE `optimistica`.`colgdispatchs` (
    `_id`                            STRING,
    `type`                           STRING,
    `parentid`                       STRING,
    `createdat`                      TIMESTAMP,
    `lastmodified`                   STRING,
    `code`                           STRING,
    `terminal`                       STRING,
    `chargegiver`                    STRING,
    `center`                         STRING,
    `travelnumber`                   STRING,
    `dispatchnumber`                 STRING,
    `receivenumber`                  STRING,
    `sendnumber`                     STRING,
    `departuredate`                  TIMESTAMP,
    `departuredateterminal`          TIMESTAMP,
    `arrivaldate`                    TIMESTAMP,
    `confirmeddeparturedateterminal` STRING,
    `confirmedarrivaldate`           STRING,
    `client`                         STRING,
    `customername`                   STRING,
    `customerapies`                  STRING,
    `productcode`                    STRING,
    `product`                        STRING,
    `shipmentid`                     STRING,
    `vehicle`                        STRING,
    `scenarioid`                     INT,
    `volume`                         INT,
    `originalvolume`                 INT,
    `availabilityid`                 STRING,
    `terminalcontacttime`            DECIMAL(18,6),
    `terminalloadtime`               DECIMAL(18,6),
    `terminaltraveltime`             DECIMAL(18,6),
    `shipmentvolume`                 INT,
    `traveltoclienttime`             DECIMAL(18,6),
    `clientcontacttime`              DECIMAL(18,6),
    `clientlaboratorytime`           DECIMAL(18,6),
    `clientloadtime`                 DECIMAL(18,6),
    `clientunloadtime`               DECIMAL(18,6),
    `departure`                      TIMESTAMP,
    `quantityamount`                 INT,
    `quantityunit`                   STRING,
    `opnumber`                       STRING,
    `traderepresentative`            STRING,
    `areadescription`                STRING,
    `businessunit`                   STRING,
    `action`                         STRING,
    `deleted`                        BOOLEAN,
    `rejected`                       BOOLEAN,
    `confirmed`                      BOOLEAN,
    `deviation`                      BOOLEAN,
    `fromdeviation`                  BOOLEAN,
    `imported`                       BOOLEAN,
    `integration`                    BOOLEAN,
    `user`                           STRING,
    `hassinergy`                     BOOLEAN,
    `hassinergymanual`               BOOLEAN,
    `dropsnumber`                    INT,
    `interplant`                     BOOLEAN,
    `isgap`                          BOOLEAN,
    `traveltype`                     STRING,
    `routestopinfo`                  STRING,

    -- Derivada del ObjectId Mongo.
    `objectid_created_at`             TIMESTAMP,

    -- Trazabilidad tecnica del pipeline.
    `batch_id`                        TIMESTAMP,
    `load_process_id`                 BIGINT,
    `silver_processed_at`             TIMESTAMP
)
ROW FORMAT SERDE 'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
STORED BY 'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION 'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/cleansed/colgdispatchs'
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


-- =============================================================================
-- VALIDACIONES POST-CREACION
-- =============================================================================

DESCRIBE FORMATTED optimistica.colgdispatchs_lnd;
DESCRIBE FORMATTED optimistica.colgdispatchs_stg;
DESCRIBE FORMATTED optimistica.colgdispatchs;

SHOW CREATE TABLE optimistica.colgdispatchs_lnd;
SHOW CREATE TABLE optimistica.colgdispatchs_stg;
SHOW CREATE TABLE optimistica.colgdispatchs;
