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
    .appName("Carga_DIM_SCENARIO_Optimistica")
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
TABLA_DESTINO  = "optimistica.ind_dim_scenario_optimistica"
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
        col("scenario_id").cast("integer").alias("Scenario_Cd"),
        col("scenario_name").alias("Scenario_Name_Desc"),
        col("scenario_context").alias("Scenario_Context_Desc"),
        col("scenario_description").alias("Scenario_Description_Desc"),
        coalesce(
            to_timestamp(col("scenario_horizonplanningdate"), "yyyy-MM-dd'T'HH:mm:ss"),
            to_timestamp(col("scenario_horizonplanningdate"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSSS'Z'")
        ).alias("Scenario_Horizon_Planning_Dttm")
    ).distinct().filter(col("Scenario_Cd").isNotNull())

    max_id = spark.sql(f"SELECT COALESCE(MAX(Scenario_Id), 0) AS max_id FROM {TABLA_DESTINO}").collect()[0]['max_id']

    df_nuevo = df_nuevo.withColumn(
        "Scenario_Id", (row_number().over(Window.orderBy("Scenario_Cd")) + max_id).cast("integer")
    ).withColumn("Load_Process_Id", lit(load_process_id).cast("integer"))

    df_nuevo.createOrReplaceTempView("tmp_scenario")

    spark.sql(f"""
        MERGE INTO {TABLA_DESTINO} AS target
        USING tmp_scenario AS source
        ON target.Scenario_Cd = source.Scenario_Cd
        WHEN MATCHED THEN UPDATE SET
            Scenario_Name_Desc = source.Scenario_Name_Desc,
            Scenario_Context_Desc = source.Scenario_Context_Desc,
            Scenario_Description_Desc = source.Scenario_Description_Desc,
            Scenario_Horizon_Planning_Dttm = source.Scenario_Horizon_Planning_Dttm,
            Load_Process_Id = source.Load_Process_Id
        WHEN NOT MATCHED THEN
            INSERT (Scenario_Id, Scenario_Cd, Scenario_Name_Desc, Scenario_Context_Desc,
                    Scenario_Description_Desc, Scenario_Horizon_Planning_Dttm, Load_Process_Id)
            VALUES (source.Scenario_Id, source.Scenario_Cd, source.Scenario_Name_Desc,
                    source.Scenario_Context_Desc, source.Scenario_Description_Desc,
                    source.Scenario_Horizon_Planning_Dttm, source.Load_Process_Id)
    """)

    logger.info(f"Carga OK - {TABLA_DESTINO} - load_process_id: {load_process_id}")

except Exception as e:
    logger.error("ERROR en carga DIM SCENARIO Optimistica")
    logger.error(str(e))
    logger.error(traceback.format_exc())
    sys.exit(1)

finally:
    spark.stop()
