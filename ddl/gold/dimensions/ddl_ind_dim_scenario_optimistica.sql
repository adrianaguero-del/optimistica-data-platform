-- =====================================================================================
-- OPTIMISTICA - GOLD - DIMENSION SCENARIO  (v2)
-- Tabla: optimistica.ind_dim_scenario_optimistica
--
-- Fuentes:
--   optimistica.colgappoptimizationqueue.scenario_id
--   optimistica.colgdispatchs.scenarioid
--
-- scenario_id   = clave sustituta Gold
-- scenario_cd   = identificador natural de los origenes
-- scenario_code = no se usa: en DEV es constante (= 1)
--
-- Cambio v2 [CONFIRMADO 2026-08-05]:
--   scenario_horizon_planning_dttm SALE del contrato.
--   Evidencia: 700 de 701 escenarios presentan 24 valores distintos de
--   scenario_horizonplanningdate_raw (uno por corrida horaria). El campo
--   describe la corrida, no el escenario, y es incompatible con el grano
--   de la dimension (una fila por escenario). Se evalua su incorporacion
--   a la fact, donde el grano corresponde. El dato permanece en Silver.
--
--   Nota: en Silver la columna se llama scenario_horizonplanningdate_raw
--   y es STRING (el job Silver la renombro por replicar dwdate).
--
-- Antes de recrear:
--   ALTER TABLE optimistica.ind_dim_scenario_optimistica
--     SET TBLPROPERTIES ('external.table.purge'='TRUE');
--   DROP TABLE optimistica.ind_dim_scenario_optimistica;
--   Verificar que el LOCATION quede vacio, incluida metadata/.
-- =====================================================================================

CREATE EXTERNAL TABLE optimistica.ind_dim_scenario_optimistica (
    scenario_id                    INT
        COMMENT 'Clave sustituta Gold. -1 identifica el miembro desconocido',
    scenario_cd                    INT
        COMMENT 'Identificador natural del escenario. -1 para desconocido',
    scenario_name_desc             STRING
        COMMENT 'Nombre vigente. N/A cuando no esta disponible',
    scenario_context_desc          STRING
        COMMENT 'Contexto vigente. N/A cuando no esta disponible',
    scenario_description_desc      STRING
        COMMENT 'Descripcion vigente. N/A cuando no esta disponible',
    load_process_id                BIGINT
        COMMENT 'Corrida que inserto o modifico la version vigente'
)
ROW FORMAT SERDE
    'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
STORED BY
    'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION
    'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_scenario_optimistica'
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