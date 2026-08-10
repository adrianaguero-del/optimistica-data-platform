import sys
import logging
import traceback
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, row_number, to_timestamp, coalesce
from pyspark.sql.window import Window

# ==================================
# Spark
# ==================================
spark = (
    SparkSession.builder
    .appName("Carga_DIM_SCENARIOATTACHED_Optimistica")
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
TABLA_CLEANSED = "optimistica.colgappoptimizationqueue"
TABLA_DESTINO  = "optimistica.ind_dim_scenarioattached_optimistica"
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
        col("scenarioattached_name").alias("Scenarioattached_Name_Desc"),
        col("scenarioattached_comment").alias("Scenarioattached_Comment_Desc"),
        coalesce(
            to_timestamp(col("scenarioattached_horizonplanningdate"), "yyyy-MM-dd'T'HH:mm:ss"),
            to_timestamp(col("scenarioattached_horizonplanningdate"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSSS'Z'")
        ).alias("Scenarioattached_Horizon_Planning_Dttm"),
        coalesce(
            to_timestamp(col("scenarioattached_publishdate"), "yyyy-MM-dd'T'HH:mm:ss"),
            to_timestamp(col("scenarioattached_publishdate"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSSS'Z'")
        ).alias("Scenarioattached_Publish_Dttm"),
        col("scenarioattached_published").alias("Scenarioattached_Published_Ind"),
        col("scenarioattached_status").alias("Scenarioattached_Status_Desc")
    ).distinct().filter(col("Scenarioattached_Name_Desc").isNotNull())

    max_id = spark.sql(f"SELECT COALESCE(MAX(Scenarioattached_Id), 0) AS max_id FROM {TABLA_DESTINO}").collect()[0]['max_id']

    df_nuevo = df_nuevo.withColumn(
        "Scenarioattached_Id", (row_number().over(Window.orderBy("Scenarioattached_Name_Desc")) + max_id).cast("integer")
    ).withColumn("Load_Process_Id", lit(load_process_id).cast("integer"))

    df_nuevo.createOrReplaceTempView("tmp_scenarioattached")

    spark.sql(f"""
        MERGE INTO {TABLA_DESTINO} AS target
        USING tmp_scenarioattached AS source
        ON target.Scenarioattached_Name_Desc = source.Scenarioattached_Name_Desc
        WHEN MATCHED THEN UPDATE SET
            Scenarioattached_Comment_Desc = source.Scenarioattached_Comment_Desc,
            Scenarioattached_Horizon_Planning_Dttm = source.Scenarioattached_Horizon_Planning_Dttm,
            Scenarioattached_Publish_Dttm = source.Scenarioattached_Publish_Dttm,
            Scenarioattached_Published_Ind = source.Scenarioattached_Published_Ind,
            Scenarioattached_Status_Desc = source.Scenarioattached_Status_Desc,
            Load_Process_Id = source.Load_Process_Id
        WHEN NOT MATCHED THEN
            INSERT (Scenarioattached_Id, Scenarioattached_Name_Desc, Scenarioattached_Comment_Desc,
                    Scenarioattached_Horizon_Planning_Dttm, Scenarioattached_Publish_Dttm,
                    Scenarioattached_Published_Ind, Scenarioattached_Status_Desc, Load_Process_Id)
            VALUES (source.Scenarioattached_Id, source.Scenarioattached_Name_Desc, source.Scenarioattached_Comment_Desc,
                    source.Scenarioattached_Horizon_Planning_Dttm, source.Scenarioattached_Publish_Dttm,
                    source.Scenarioattached_Published_Ind, source.Scenarioattached_Status_Desc, source.Load_Process_Id)
    """)

    logger.info(f"Carga OK - {TABLA_DESTINO} - load_process_id: {load_process_id}")

except Exception as e:
    logger.error("ERROR en carga DIM SCENARIOATTACHED Optimistica")
    logger.error(str(e))
    logger.error(traceback.format_exc())
    sys.exit(1)

finally:
    spark.stop()
