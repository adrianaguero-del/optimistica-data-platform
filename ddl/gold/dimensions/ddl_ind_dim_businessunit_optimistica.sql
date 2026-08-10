-- =====================================================================================
-- OPTIMISTICA - GOLD - DIMENSION BUSINESS UNIT
-- Tabla: optimistica.ind_dim_businessunit_optimistica
--
-- ESTADO:
--   Contrato PROVISIONAL. En DEV, businessunit y areadescription vienen
--   nulos en las 35 filas. Debe revalidarse funcionalmente en TEST.
--
-- IMPORTANTE:
-- 1) El LOCATION fue confirmado sobre la tabla heredada.
-- 2) Antes de recrearla:
--      ALTER TABLE optimistica.ind_dim_businessunit_optimistica
--      SET TBLPROPERTIES ('external.table.purge'='true');
--
--      DROP TABLE optimistica.ind_dim_businessunit_optimistica;
--
--      Comprobar que el LOCATION, incluida metadata/, quede vacio;
--      recien entonces ejecutar este CREATE.
-- 3) No copiar propiedades generadas por Iceberg desde SHOW CREATE TABLE.
-- =====================================================================================

CREATE EXTERNAL TABLE optimistica.ind_dim_businessunit_optimistica (
    businessunit_id          INT
        COMMENT 'Clave sustituta de Business Unit. -1 identifica el miembro desconocido',
    businessunit_desc        STRING
        COMMENT 'Valor natural provisional. TRIM(colgdispatchs.businessunit). N/A en el miembro desconocido',
    areadescription_desc     STRING
        COMMENT 'Descripcion de area asociada. TRIM(colgdispatchs.areadescription). N/A en el miembro desconocido',
    load_process_id          BIGINT
        COMMENT 'Corrida que escribio esta version de la fila. Una fila sin cambios no se reescribe'
)
ROW FORMAT SERDE
    'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
STORED BY
    'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION
    'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_businessunit_optimistica'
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
    'write.metadata.delete-after-commit.enabled' = 'true',
    'external.table.purge'                       = 'true'
);
