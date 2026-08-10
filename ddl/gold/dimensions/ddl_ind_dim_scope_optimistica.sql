-- =====================================================================================
-- OPTIMISTICA - GOLD - DIMENSION SCOPE
-- Tabla: optimistica.ind_dim_scope_optimistica
--
-- Fuente:
--   optimistica.colgappoptimizationqueue.scope
--
-- Grano:
--   una fila por TRIM(scope)
--
-- IMPORTANTE:
-- 1) Scope es insert-only.
-- 2) Los nulos/vacíos no se cargan; la fact debe usar scope_id = -1.
-- 3) load_process_id se define como BIGINT.
-- 4) Antes de recrear la tabla, eliminar completamente el LOCATION heredado,
--    incluida la carpeta metadata/.
-- =====================================================================================

CREATE EXTERNAL TABLE optimistica.ind_dim_scope_optimistica (
    scope_id          INT
        COMMENT 'Clave sustituta Gold. -1 identifica el miembro desconocido',
    scope_desc        STRING
        COMMENT 'Valor natural de Scope: TRIM(colgappoptimizationqueue.scope)',
    load_process_id   BIGINT
        COMMENT 'Corrida que insertó la fila'
)
ROW FORMAT SERDE
    'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
STORED BY
    'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION
    'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_scope_optimistica'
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
