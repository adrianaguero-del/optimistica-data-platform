-- =====================================================================================
-- OPTIMISTICA - GOLD - FACT DISPATCH (v2 FINAL)
-- Tabla: optimistica.ind_ft_dispatch_optimistica
--
-- Fuente:
--   optimistica.colgdispatchs
--
-- Grano:
--   una fila por documento MongoDB: Silver._id
--
-- PK lógica:
--   dispatch_id = Silver._id
--
-- Decisiones:
--   - dispatchnumber_cd = Silver.code
--   - travelnumber_cd   = Silver.travelnumber
--   - no se incluye dw_dttm porque Silver Dispatch no contiene dwdate
--   - load_process_id se define como BIGINT
--
-- IMPORTANTE ANTES DE RECREAR:
--   SHOW TBLPROPERTIES optimistica.ind_ft_dispatch_optimistica
--       ('external.table.purge');
--
--   ALTER TABLE optimistica.ind_ft_dispatch_optimistica
--       SET TBLPROPERTIES ('external.table.purge'='true');
--
--   DROP TABLE optimistica.ind_ft_dispatch_optimistica;
--
-- Luego verificar que el LOCATION haya quedado vacío, incluida metadata/.
-- =====================================================================================

CREATE EXTERNAL TABLE optimistica.ind_ft_dispatch_optimistica (
    dispatch_id               STRING
        COMMENT 'PK lógica. Identificador _id del documento MongoDB',
    terminal_id               INT
        COMMENT 'FK sustituta a ind_dim_terminal_optimistica',
    vehicle_id                INT
        COMMENT 'FK sustituta a ind_dim_vehicle_optimistica',
    product_id                INT
        COMMENT 'FK sustituta a ind_dim_product_optimistica',
    client_id                 INT
        COMMENT 'FK sustituta a ind_dim_client_optimistica',
    businessunit_id           INT
        COMMENT 'FK sustituta a ind_dim_businessunit_optimistica',
    scenario_id               INT
        COMMENT 'FK sustituta a ind_dim_scenario_optimistica',
    travelnumber_cd           STRING
        COMMENT 'Número de viaje: CAST(Silver.travelnumber AS STRING)',
    dispatchnumber_cd         STRING
        COMMENT 'Número/código de despacho: TRIM(Silver.code). En DEV code coincide con opnumber; Silver.dispatchnumber está nulo',
    departure_dttm            TIMESTAMP
        COMMENT 'Fecha y hora de salida: Silver.departuredate',
    arrival_dttm              TIMESTAMP
        COMMENT 'Fecha y hora de llegada: Silver.arrivaldate',
    volume_qty                DECIMAL(18,6)
        COMMENT 'Volumen informado en Silver.volume',
    quantityamount_qty        DECIMAL(18,6)
        COMMENT 'Cantidad informada en Silver.quantityamount',
    deleted_ind               BOOLEAN
        COMMENT 'Indicador lógico de eliminación: Silver.deleted',
    confirmed_ind             BOOLEAN
        COMMENT 'Indicador de confirmación: Silver.confirmed',
    load_process_id           BIGINT
        COMMENT 'Identificador de la corrida que reconstruyó la fact'
)
ROW FORMAT SERDE
    'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
STORED BY
    'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION
    'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_ft_dispatch_optimistica'
TBLPROPERTIES (
    'external.table.purge'                        = 'true',
    'format-version'                              = '2',
    'write.format.default'                        = 'parquet',
    'write.parquet.compression-codec'             = 'zstd',
    'parquet.compression'                         = 'zstd',
    'write.target-file-size-bytes'                = '134217728',
    'write.parquet.row-group-size-bytes'          = '134217728',
    'parquet.block.size'                          = '134217728',
    'write.delete.mode'                           = 'merge-on-read',
    'write.merge.mode'                            = 'merge-on-read',
    'write.update.mode'                           = 'merge-on-read',
    'write.distribution-mode'                     = 'hash',
    'history.expire.max-snapshot-age-ms'          = '604800000',
    'history.expire.min-snapshots-to-keep'        = '7',
    'write.metadata.previous-versions-max'        = '7',
    'write.metadata.delete-after-commit.enabled'  = 'true'
);
