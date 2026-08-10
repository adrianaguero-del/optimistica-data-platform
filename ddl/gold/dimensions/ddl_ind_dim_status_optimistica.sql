-- =====================================================================================
-- OPTIMISTICA - GOLD - DIMENSION STATUS
-- Tabla: optimistica.ind_dim_status_optimistica
--
-- Fuente:
--   optimistica.colgappoptimizationqueue.status
--
-- Grano:
--   una fila por TRIM(status)
--
-- Nota:
--   status representa el resultado/estado operativo del solver.
--   No confundir con scenarioattached_status, que representa el estado del workflow.
-- =====================================================================================

CREATE EXTERNAL TABLE optimistica.ind_dim_status_optimistica (
    status_id          INT
        COMMENT 'Clave sustituta Gold. -1 identifica el miembro desconocido',
    status_desc        STRING
        COMMENT 'Resultado del solver: TRIM(colgappoptimizationqueue.status). No confundir con scenarioattached_status, que representa el estado del workflow',
    load_process_id    BIGINT
        COMMENT 'Corrida que insertó la fila'
)
ROW FORMAT SERDE
    'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
STORED BY
    'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION
    'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_status_optimistica'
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
