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
    .appName("Carga_DIM_VEHICLE_Optimistica")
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
TABLA_DESTINO  = "optimistica.ind_dim_vehicle_optimistica"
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
        col("vehicle").alias("Vehicle_Desc")
    ).distinct().filter(col("Vehicle_Desc").isNotNull())

    max_id = spark.sql(f"SELECT COALESCE(MAX(Vehicle_Id), 0) AS max_id FROM {TABLA_DESTINO}").collect()[0]['max_id']

    df_nuevo = df_nuevo.withColumn(
        "Vehicle_Id", (row_number().over(Window.orderBy("Vehicle_Desc")) + max_id).cast("integer")
    ).withColumn("Load_Process_Id", lit(load_process_id).cast("integer"))

    df_nuevo.createOrReplaceTempView("tmp_vehicle")

    spark.sql(f"""
        MERGE INTO {TABLA_DESTINO} AS target
        USING tmp_vehicle AS source
        ON target.Vehicle_Desc = source.Vehicle_Desc
        WHEN NOT MATCHED THEN
            INSERT (Vehicle_Id, Vehicle_Desc, Load_Process_Id)
            VALUES (source.Vehicle_Id, source.Vehicle_Desc, source.Load_Process_Id)
    """)

    logger.info(f"Carga OK - {TABLA_DESTINO} - load_process_id: {load_process_id}")

except Exception as e:
    logger.error("ERROR en carga DIM VEHICLE Optimistica")
    logger.error(str(e))
    logger.error(traceback.format_exc())
    sys.exit(1)

finally:
    spark.stop()



show create table optimistica.ind_dim_vehicle_optimistica;
1 CREATE EXTERNAL TABLE `optimistica`.`ind_dim_vehicle_optimistica`(
2   `vehicle_id` int, 
3   `vehicle_desc` string, 
4   `load_process_id` int)
5 ROW FORMAT SERDE 
6   'org.apache.iceberg.mr.hive.HiveIcebergSerDe' 
7 STORED BY 
8   'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler' 
9 
10 LOCATION
11   'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_vehicle_optimistica'
12 TBLPROPERTIES (
13   'bucketing_version'='2', 
14   'current-schema'='{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"vehicle_id","required":false,"type":"int"},{"id":2,"name":"vehicle_desc","required":false,"type":"string"},{"id":3,"name":"load_process_id","required":false,"type":"int"}]}', 
15   'current-snapshot-id'='5903807337294825656', 
16   'current-snapshot-summary'='{"added-data-files":"1","added-records":"3","added-files-size":"1088","changed-partition-count":"1","total-records":"3","total-files-size":"1088","total-data-files":"1","total-delete-files":"0","total-position-deletes":"0","total-equality-deletes":"0"}', 
17   'current-snapshot-timestamp-ms'='1782918067676', 
18   'format-version'='2', 
19   'iceberg.orc.files.only'='false', 
20   'metadata_location'='abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_vehicle_optimistica/metadata/00002-3d5d18a1-7ddf-490f-b805-228a38d44c6b.metadata.json', 
21   'parquet.compression'='zstd', 
22   'previous_metadata_location'='abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_vehicle_optimistica/metadata/00000-733aac4a-4962-4f6e-b431-8959ce883224.metadata.json', 
23   'serialization.format'='1', 
24   'snapshot-count'='1', 
25   'table_type'='ICEBERG', 
26   'transient_lastDdlTime'='1782918069', 
27   'uuid'='4e75e343-7e81-416f-af5a-7f18b2fd8a09', 
28   'write.delete.mode'='merge-on-read', 
29   'write.format.default'='parquet', 
30   'write.merge.mode'='merge-on-read', 
31   'write.metadata.delete-after-commit.enabled'='true', 
32   'write.metadata.previous-versions-max'='7', 
33   'write.parquet.compression-codec'='zstd', 
34   'write.target-file-size-bytes'='134217728', 
35   'write.update.mode'='merge-on-read')



select * from optimistica.ind_dim_vehicle_optimistica;
--vehicle_id vehicle_desc load_process_id
1 1 AB506SA 1
2 2 AB506SB 1
3 3 AF258PN 1