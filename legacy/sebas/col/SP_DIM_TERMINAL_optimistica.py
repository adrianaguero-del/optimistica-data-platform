import sys
import logging
import traceback
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, row_number
from pyspark.sql.window import Window

# ==================================
# Spark
# ==================================
spark = (
    SparkSession.builder
    .appName("Carga_DIM_TERMINAL_Optimistica")
    .enableHiveSupport()
    .getOrCreate()
)

spark.conf.set("spark.sql.legacy.timeParserPolicy", "LEGACY")
spark.conf.set("spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog")
spark.conf.set("spark.sql.catalog.spark_catalog.type", "hive")

# ==================================
# Logging
# ==================================
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# ==================================
# Parámetros
# ==================================
TABLA_CLEANSED = "optimistica.colgdisptachs"
TABLA_DESTINO  = "optimistica.ind_dim_terminal_optimistica"
load_process_id = int(sys.argv[1])
logger.info(f"load_process_id: {load_process_id}")

# ==================================
# Proceso principal
# ==================================
try:
    if not spark.catalog.tableExists(TABLA_CLEANSED):
        raise Exception(f"No existe tabla origen {TABLA_CLEANSED}")
    if not spark.catalog.tableExists(TABLA_DESTINO):
        raise Exception(f"No existe tabla destino {TABLA_DESTINO}")

    df_cleansed = spark.table(TABLA_CLEANSED)
    df_cleansed = df_cleansed.toDF(*[c.lower() for c in df_cleansed.columns])

    if df_cleansed.count() == 0:
        raise Exception("Tabla Cleansed sin registros")

    df_nuevo = df_cleansed.select(
        col("terminal").alias("Terminal_Cd"),
        col("center").alias("Center_Desc")
    ).distinct().filter(col("Terminal_Cd").isNotNull())

    max_id = spark.sql(f"SELECT COALESCE(MAX(Terminal_Id), 0) AS max_id FROM {TABLA_DESTINO}").collect()[0]['max_id']

    df_nuevo = df_nuevo.withColumn(
        "Terminal_Id", (row_number().over(Window.orderBy("Terminal_Cd")) + max_id).cast("integer")
    ).withColumn("Load_Process_Id", lit(load_process_id).cast("integer"))

    df_nuevo.createOrReplaceTempView("tmp_terminal")

    spark.sql(f"""
        MERGE INTO {TABLA_DESTINO} AS target
        USING tmp_terminal AS source
        ON target.Terminal_Cd = source.Terminal_Cd
        WHEN MATCHED THEN UPDATE SET
            Center_Desc = source.Center_Desc,
            Load_Process_Id = source.Load_Process_Id
        WHEN NOT MATCHED THEN
            INSERT (Terminal_Id, Terminal_Cd, Center_Desc, Load_Process_Id)
            VALUES (source.Terminal_Id, source.Terminal_Cd, source.Center_Desc, source.Load_Process_Id)
    """)

    logger.info(f"Carga OK - {TABLA_DESTINO} - load_process_id: {load_process_id}")

except Exception as e:
    logger.error("ERROR en carga DIM TERMINAL Optimistica")
    logger.error(str(e))
    logger.error(traceback.format_exc())
    sys.exit(1)

finally:
    spark.stop()




show create table optimistica.ind_dim_terminal_optimistica;

1 CREATE EXTERNAL TABLE `optimistica`.`ind_dim_terminal_optimistica`(
2   `terminal_id` int, 
3   `terminal_cd` string, 
4   `center_desc` string, 
5   `load_process_id` int)
6 ROW FORMAT SERDE 
7   'org.apache.iceberg.mr.hive.HiveIcebergSerDe' 
8 STORED BY 
9   'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler' 
10 
11 LOCATION
12   'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_terminal_optimistica'
13 TBLPROPERTIES (
14   'bucketing_version'='2', 
15   'current-schema'='{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"terminal_id","required":false,"type":"int"},{"id":2,"name":"terminal_cd","required":false,"type":"string"},{"id":3,"name":"center_desc","required":false,"type":"string"},{"id":4,"name":"load_process_id","required":false,"type":"int"}]}', 
16   'current-snapshot-id'='5497695487711911277', 
17   'current-snapshot-summary'='{"added-data-files":"1","added-records":"2","added-files-size":"1477","changed-partition-count":"1","total-records":"2","total-files-size":"1477","total-data-files":"1","total-delete-files":"0","total-position-deletes":"0","total-equality-deletes":"0"}', 
18   'current-snapshot-timestamp-ms'='1782918055860', 
19   'format-version'='2', 
20   'iceberg.orc.files.only'='false', 
21   'metadata_location'='abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_terminal_optimistica/metadata/00002-5eb9a995-f537-484d-911b-3fb530755411.metadata.json', 
22   'parquet.compression'='zstd', 
23   'previous_metadata_location'='abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_terminal_optimistica/metadata/00000-f5ff0dfb-21ea-412c-abfc-5ea570a9eac7.metadata.json', 
24   'serialization.format'='1', 
25   'snapshot-count'='1', 
26   'table_type'='ICEBERG', 
27   'transient_lastDdlTime'='1782918057', 
28   'uuid'='98f7715b-6134-4324-91a0-65bcf7d7ac9f', 
29   'write.delete.mode'='merge-on-read', 
30   'write.format.default'='parquet', 
31   'write.merge.mode'='merge-on-read', 
32   'write.metadata.delete-after-commit.enabled'='true', 
33   'write.metadata.previous-versions-max'='7', 
34   'write.parquet.compression-codec'='zstd', 
35   'write.target-file-size-bytes'='134217728', 
36   'write.update.mode'='merge-on-read')
