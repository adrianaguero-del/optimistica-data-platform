-- =====================================================================================
-- OPTIMISTICA - GOLD - DIMENSION VEHICLE
-- Tabla: optimistica.ind_dim_vehicle_optimistica
--
-- Cambios respecto del modelo heredado:
--   vehicle_desc     -> vehicle_cd     los valores son patentes o
--                                      identificadores, no descripciones
--   load_process_id  INT -> BIGINT     los identificadores tienen 14 digitos
--   + miembro desconocido vehicle_id = -1
--
-- PENDIENTE ANTES DE EJECUTAR:
--   Verificar si la tabla heredada existe fisicamente y cual es su LOCATION:
--       DESCRIBE FORMATTED optimistica.ind_dim_vehicle_optimistica;
--   El LOCATION de abajo replica el patron confirmado en la dimension
--   Terminal, pero no fue verificado sobre esta tabla.
--
-- SECUENCIA DE RECREACION SEGURA (si la tabla ya existe):
--   1. verificar que no tenga consumidores activos:
--          SHOW TABLES IN d_dim_cdp;
--
--   2. las tablas heredadas NO traen external.table.purge. Sin esa
--      propiedad el DROP no borra los archivos y el CREATE caeria sobre
--      metadata Iceberg viva:
--          ALTER TABLE optimistica.ind_dim_vehicle_optimistica
--          SET TBLPROPERTIES ('external.table.purge'='true');
--
--   3. confirmar que quedo seteada:
--          SHOW TBLPROPERTIES optimistica.ind_dim_vehicle_optimistica
--          ('external.table.purge');
--
--   4. DROP TABLE optimistica.ind_dim_vehicle_optimistica;
--
--   5. comprobar que el LOCATION fisico quedo vacio, incluida la
--      subcarpeta metadata/;
--
--   6. recien entonces ejecutar este CREATE.
--
-- NOTA SOBRE TBLPROPERTIES:
--   Se conserva merge-on-read por consistencia con el resto del proyecto.
--   Para una dimension de pocas filas copy-on-write seria preferible, pero
--   la decision queda postergada hasta definir el mantenimiento Iceberg.
--   Es reversible con ALTER TABLE SET TBLPROPERTIES, sin tocar el dato.
-- =====================================================================================

CREATE EXTERNAL TABLE optimistica.ind_dim_vehicle_optimistica (
    vehicle_id        INT
        COMMENT 'Clave sustituta del vehiculo. -1 identifica el miembro desconocido',
    vehicle_cd        STRING
        COMMENT 'Identificador natural del vehiculo. TRIM(colgdispatchs.vehicle). N/A en el miembro desconocido',
    load_process_id   BIGINT
        COMMENT 'Corrida que incorporo el vehiculo a la dimension. Insert-only: no se reescribe'
)
ROW FORMAT SERDE
    'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
STORED BY
    'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION
    'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_vehicle_optimistica'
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
