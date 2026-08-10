-- =====================================================================================
-- OPTIMISTICA - GOLD - DIMENSION CLIENT (v2)
-- Tabla: optimistica.ind_dim_client_optimistica
--
-- IMPORTANTE:
-- 1) Este archivo contiene unicamente el CREATE consolidado.
-- 2) El LOCATION fue confirmado sobre la tabla heredada.
-- 3) Antes de recrearla:
--      a. verificar que no tenga consumidores activos;
--      b. ejecutar:
--           ALTER TABLE optimistica.ind_dim_client_optimistica
--           SET TBLPROPERTIES ('external.table.purge'='true');
--           DROP TABLE optimistica.ind_dim_client_optimistica;
--      c. comprobar que el LOCATION fisico, incluida metadata/, quede vacio;
--      d. recien entonces ejecutar este CREATE.
-- 4) No copiar propiedades generadas por Iceberg desde SHOW CREATE TABLE.
-- =====================================================================================

CREATE EXTERNAL TABLE optimistica.ind_dim_client_optimistica (
    client_id         INT
        COMMENT 'Clave sustituta del cliente. -1 identifica el miembro desconocido',
    client_cd         STRING
        COMMENT 'Codigo natural del cliente. TRIM(colgdispatchs.client). N/A en el miembro desconocido',
    client_desc       STRING
        COMMENT 'Descripcion vigente del cliente. TRIM(colgdispatchs.customername). N/A en el miembro desconocido',
    load_process_id   BIGINT
        COMMENT 'Corrida que escribio esta version de la fila. Una fila sin cambios no se reescribe'
)
ROW FORMAT SERDE
    'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
STORED BY
    'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION
    'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_client_optimistica'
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
