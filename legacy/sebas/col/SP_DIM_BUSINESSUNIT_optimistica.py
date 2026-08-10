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
    .appName("Carga_DIM_BUSINESSUNIT_Optimistica")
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
TABLA_DESTINO  = "optimistica.ind_dim_businessunit_optimistica"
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
        col("businessunit").alias("BusinessUnit_Desc"),
        col("areadescription").alias("AreaDescription_Desc")
    ).distinct().filter(col("BusinessUnit_Desc").isNotNull())

    max_id = spark.sql(f"SELECT COALESCE(MAX(BusinessUnit_Id), 0) AS max_id FROM {TABLA_DESTINO}").collect()[0]['max_id']

    df_nuevo = df_nuevo.withColumn(
        "BusinessUnit_Id", (row_number().over(Window.orderBy("BusinessUnit_Desc")) + max_id).cast("integer")
    ).withColumn("Load_Process_Id", lit(load_process_id).cast("integer"))

    df_nuevo.createOrReplaceTempView("tmp_businessunit")

    spark.sql(f"""
        MERGE INTO {TABLA_DESTINO} AS target
        USING tmp_businessunit AS source
        ON target.BusinessUnit_Desc = source.BusinessUnit_Desc
        WHEN MATCHED THEN UPDATE SET
            AreaDescription_Desc = source.AreaDescription_Desc,
            Load_Process_Id = source.Load_Process_Id
        WHEN NOT MATCHED THEN
            INSERT (BusinessUnit_Id, BusinessUnit_Desc, AreaDescription_Desc, Load_Process_Id)
            VALUES (source.BusinessUnit_Id, source.BusinessUnit_Desc, source.AreaDescription_Desc, source.Load_Process_Id)
    """)

    logger.info(f"Carga OK - {TABLA_DESTINO} - load_process_id: {load_process_id}")

except Exception as e:
    logger.error("ERROR en carga DIM BUSINESSUNIT Optimistica")
    logger.error(str(e))
    logger.error(traceback.format_exc())
    sys.exit(1)

finally:
    spark.stop()
