-- =====================================================================================
-- OPTIMISTICA - GOLD - DIMENSION SCENARIO ATTACHED (v3 final)
-- Tabla: optimistica.ind_dim_scenarioattached_optimistica
--
-- Fuente:
--   optimistica.colgappoptimizationqueue
--   optimistica.ind_dim_scenario_optimistica
--
-- Grano:
--   una fila por TRIM(scenarioattached_name)
--
-- Tipo:
--   SCD Tipo 1 selectivo
--
-- Decisiones:
--   - scenario_id es FK a ind_dim_scenario_optimistica.
--   - scenarioattached_status_desc es el estado de workflow.
--   - NO se usa ind_dim_status_optimistica porque representa el solver.
--   - horizon_planning queda fuera del contrato Gold.
--   - scenario nulo se resuelve con scenario_id = -1.
--   - scenario informado sin match hace FAIL.
--   - comments_desc y publishdate_dttm conservan NULL.
--   - load_process_id es BIGINT.
--
-- Antes de recrear:
--   ALTER TABLE optimistica.ind_dim_scenarioattached_optimistica
--   SET TBLPROPERTIES ('external.table.purge'='TRUE');
--
--   DROP TABLE optimistica.ind_dim_scenarioattached_optimistica;
--
-- Verificar que el LOCATION quede vacío, incluida metadata/.
-- =====================================================================================

CREATE EXTERNAL TABLE optimistica.ind_dim_scenarioattached_optimistica (
    scenarioattached_id            INT
        COMMENT 'Clave sustituta Gold. -1 identifica el miembro desconocido',
    scenarioattached_name_desc     STRING
        COMMENT 'Clave natural: TRIM(Silver.scenarioattached_name)',
    scenario_id                    INT
        COMMENT 'FK a ind_dim_scenario_optimistica. -1 si el escenario no viene informado',
    scenarioattached_status_desc   STRING
        COMMENT 'Estado de workflow: Completed, Inprogress o NEW. No es el status del solver',
    published_ind                  BOOLEAN
        COMMENT 'Indicador de publicación',
    publishdate_dttm               TIMESTAMP
        COMMENT 'Fecha de publicación opcional. Conserva NULL',
    comments_desc                  STRING
        COMMENT 'Comentario opcional. Conserva NULL',
    load_process_id                BIGINT
        COMMENT 'Corrida que insertó o modificó la versión vigente'
)
ROW FORMAT SERDE
    'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
STORED BY
    'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION
    'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_scenarioattached_optimistica'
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
