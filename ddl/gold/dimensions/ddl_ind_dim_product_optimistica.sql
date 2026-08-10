-- =====================================================================================
-- OPTIMISTICA - GOLD - DIMENSION PRODUCT  (v2)
-- Tabla: optimistica.ind_dim_product_optimistica
--
-- Fuente:
--   optimistica.colgdispatchs
--
-- Clave natural:
--   TRIM(productcode)
--
-- Cambios v2 respecto del DDL anterior:
--   1) Se agrega 'external.table.purge'='true' para unificar criterio con
--      Terminal, Vehicle, ScenarioAttached v2 y las dos facts. Si se decide
--      no incluirla, borrar esa linea: el resto del DDL no cambia.
--   2) El contrato de columnas NO cambia (4 columnas). Lo que cambio es la
--      regla del job ante productcode nulo/vacio: excluir del catalogo y
--      resolver a -1 en la fact, en lugar de FAIL (la justificacion del FAIL
--      dependia del grano descartado code + productcode).
--
-- IMPORTANTE:
--   1) El LOCATION fue confirmado con SHOW CREATE TABLE sobre la heredada.
--   2) La heredada NO tiene external.table.purge: antes de recrear,
--      ALTER TABLE ... SET TBLPROPERTIES ('external.table.purge'='TRUE'),
--      verificar la propiedad, DROP, y comprobar que el LOCATION quede
--      vacio incluida la carpeta metadata/.
--   3) No copiar propiedades generadas por Iceberg desde SHOW CREATE TABLE
--      (current-schema, current-snapshot-id, metadata_location, uuid, etc.).
-- =====================================================================================

CREATE EXTERNAL TABLE optimistica.ind_dim_product_optimistica (
    product_id        INT
        COMMENT 'Clave sustituta del producto. -1 identifica el miembro desconocido',
    product_cd        STRING
        COMMENT 'Codigo natural del producto. TRIM(colgdispatchs.productcode). N/A en el miembro desconocido',
    product_desc      STRING
        COMMENT 'Descripcion vigente del producto. TRIM(colgdispatchs.product). N/A en el miembro desconocido',
    load_process_id   BIGINT
        COMMENT 'Corrida que escribio esta version de la fila. Una fila sin cambios no se reescribe'
)
ROW FORMAT SERDE
    'org.apache.iceberg.mr.hive.HiveIcebergSerDe'
STORED BY
    'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION
    'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_product_optimistica'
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
