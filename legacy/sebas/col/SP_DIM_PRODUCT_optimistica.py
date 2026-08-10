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
    .appName("Carga_DIM_PRODUCT_Optimistica")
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
TABLA_DESTINO  = "optimistica.ind_dim_product_optimistica"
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
        col("productcode").alias("Product_Cd"),
        col("product").alias("Product_Desc")
    ).distinct().filter(col("Product_Cd").isNotNull())

    max_id = spark.sql(f"SELECT COALESCE(MAX(Product_Id), 0) AS max_id FROM {TABLA_DESTINO}").collect()[0]['max_id']

    df_nuevo = df_nuevo.withColumn(
        "Product_Id", (row_number().over(Window.orderBy("Product_Cd")) + max_id).cast("integer")
    ).withColumn("Load_Process_Id", lit(load_process_id).cast("integer"))

    df_nuevo.createOrReplaceTempView("tmp_product")

    spark.sql(f"""
        MERGE INTO {TABLA_DESTINO} AS target
        USING tmp_product AS source
        ON target.Product_Cd = source.Product_Cd
        WHEN MATCHED THEN UPDATE SET
            Product_Desc = source.Product_Desc,
            Load_Process_Id = source.Load_Process_Id
        WHEN NOT MATCHED THEN
            INSERT (Product_Id, Product_Cd, Product_Desc, Load_Process_Id)
            VALUES (source.Product_Id, source.Product_Cd, source.Product_Desc, source.Load_Process_Id)
    """)

    logger.info(f"Carga OK - {TABLA_DESTINO} - load_process_id: {load_process_id}")

except Exception as e:
    logger.error("ERROR en carga DIM PRODUCT Optimistica")
    logger.error(str(e))
    logger.error(traceback.format_exc())
    sys.exit(1)

finally:
    spark.stop()



show create table optimistica.ind_dim_product_optimistica;
1 CREATE EXTERNAL TABLE `optimistica`.`ind_dim_product_optimistica`(
2   `product_id` int, 
3   `product_cd` string, 
4   `product_desc` string, 
5   `load_process_id` int)
6 ROW FORMAT SERDE 
7   'org.apache.iceberg.mr.hive.HiveIcebergSerDe' 
8 STORED BY 
9   'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler' 
10 
11 LOCATION
12   'abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_product_optimistica'
13 TBLPROPERTIES (
14   'bucketing_version'='2', 
15   'current-schema'='{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"product_id","required":false,"type":"int"},{"id":2,"name":"product_cd","required":false,"type":"string"},{"id":3,"name":"product_desc","required":false,"type":"string"},{"id":4,"name":"load_process_id","required":false,"type":"int"}]}', 
16   'current-snapshot-id'='1624043656271551734', 
17   'current-snapshot-summary'='{"added-data-files":"1","added-records":"6","added-files-size":"1489","changed-partition-count":"1","total-records":"6","total-files-size":"1489","total-data-files":"1","total-delete-files":"0","total-position-deletes":"0","total-equality-deletes":"0"}', 
18   'current-snapshot-timestamp-ms'='1782918079313', 
19   'format-version'='2', 
20   'iceberg.orc.files.only'='false', 
21   'metadata_location'='abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_product_optimistica/metadata/00002-2a2641ea-3d9c-423e-bd07-f9baa8e83b01.metadata.json', 
22   'parquet.compression'='zstd', 
23   'previous_metadata_location'='abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_product_optimistica/metadata/00000-c702a66f-b573-4513-97e3-2a296d0afa49.metadata.json', 
24   'serialization.format'='1', 
25   'snapshot-count'='1', 
26   'table_type'='ICEBERG', 
27   'transient_lastDdlTime'='1782918080', 
28   'uuid'='dd5a2f9d-8cc7-4610-beab-60769074bf37', 
29   'write.delete.mode'='merge-on-read', 
30   'write.format.default'='parquet', 
31   'write.merge.mode'='merge-on-read', 
32   'write.metadata.delete-after-commit.enabled'='true', 
33   'write.metadata.previous-versions-max'='7', 
34   'write.parquet.compression-codec'='zstd', 
35   'write.target-file-size-bytes'='134217728', 
36   'write.update.mode'='merge-on-read')

select * from optimistica.ind_dim_product_optimistica;
--product_id product_cd product_desc load_process_id
1 1 401200 D.Diesel 500 1
2 2 405200 INFINIA DIESEL 1
3 3 409700 NAFTA SUPER XXI 1
4 4 409900 INFINIA 1
5 5 535500 Fame 1
6 6 853900 Etanol 1
 