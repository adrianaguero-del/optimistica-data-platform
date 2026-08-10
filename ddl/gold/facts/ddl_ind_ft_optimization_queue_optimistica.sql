-- =====================================================================================
-- OPTIMISTICA - GOLD - FACT OPTIMIZATION QUEUE (v4)
-- Tabla: optimistica.ind_ft_optimization_queue_optimistica
--
-- Fuente:
--   optimistica.colgappoptimizationqueue
--
-- Grano:
--   una fila por documento MongoDB: Silver._id
--
-- PK lógica:
--   optimization_queue_id = Silver._id
--
-- Decisión sobre horizonte:
--   scenario_horizon_planning_dttm proviene de
--   CAST(Silver.scenario_horizonplanningdate_raw AS TIMESTAMP).
--   Se incorpora a la fact porque puede variar entre documentos _id del mismo
--   scenario_cd y, por lo tanto, no depende únicamente del escenario.
--
-- Decisión sobre duración:
--   Se conserva únicamente timespent_qty, proveniente de timespent_minutes.
--   No se agrega una segunda medida derivada desde startdate/enddate.
--
-- IMPORTANTE:
-- 1) Iceberg no impone físicamente la PK; el job valida su unicidad.
-- 2) round_cd puede repetirse. Su significado funcional exacto está pendiente.
-- 3) load_process_id se define como BIGINT.
-- 4) Antes de recrear:
--      SHOW TBLPROPERTIES optimistica.ind_ft_optimization_queue_optimistica
--          ('external.table.purge');
--
--      ALTER TABLE optimistica.ind_ft_optimization_queue_optimistica
--          SET TBLPROPERTIES ('external.table.purge'='TRUE');
--
--      DROP TABLE optimistica.ind_ft_optimization_queue_optimistica;
--
--    Luego verificar que el LOCATION haya quedado vacío, incluida metadata/.
-- =====================================================================================

CREATE EXTERNAL TABLE optimistica.ind_ft_optimization_queue_optimistica (
    optimization_queue_id            STRING
        COMMENT 'PK lógica de la fact. Identificador _id del documento MongoDB',
    scenario_id                      INT
        COMMENT 'FK sustituta a ind_dim_scenario_optimistica',
    scenarioattached_id              INT
        COMMENT 'FK sustituta a ind_dim_scenarioattached_optimistica',
    scope_id                         INT
        COMMENT 'FK sustituta a ind_dim_scope_optimistica. -1 cuando scope no está informado',
    host_id                          INT
        COMMENT 'FK sustituta a ind_dim_host_optimistica. -1 cuando host no está informado',
    status_id                        INT
        COMMENT 'FK sustituta a ind_dim_status_optimistica. Representa el resultado del solver',
    operation_type_cd                STRING
        COMMENT 'Tipo de operación informado por Optimization Queue',
    round_cd                         STRING
        COMMENT 'Código round informado por Silver. Puede repetirse en varios documentos _id',
    checked_ind                      BOOLEAN
        COMMENT 'Indicador checked proveniente de Silver',
    fecha_inicial_dttm               TIMESTAMP
        COMMENT 'Fecha y hora de inicio: Silver.startdate',
    fecha_final_dttm                 TIMESTAMP
        COMMENT 'Fecha y hora de fin: Silver.enddate',
    scenario_horizon_planning_dttm   TIMESTAMP
        COMMENT 'Horizonte del documento: CAST(Silver.scenario_horizonplanningdate_raw AS TIMESTAMP)',
    timespent_qty                    DECIMAL(18,6)
        COMMENT 'Tiempo en minutos informado por el solver: Silver.timespent_minutes. Nullable y no equivalente a enddate-startdate',
    last_optimization_user_cd        STRING
        COMMENT 'Identificador Mongo del último usuario de optimización',
    dw_dttm                          TIMESTAMP
        COMMENT 'Fecha técnica de Data Warehouse: Silver.dwdate',
    dw_entity_pk_cd                  STRING
        COMMENT 'Identificador técnico de entidad: Silver.dwentitypk',
    load_process_id                  BIGINT
        COMMENT 'Identificador de la corrida que reconstruyó la fact'
)
ROW FORMAT SERDE
    'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
STORED BY
    'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION
    'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_ft_optimization_queue_optimistica'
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
