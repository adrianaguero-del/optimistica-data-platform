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
    .appName("Carga_DIM_CLIENT_Optimistica")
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
TABLA_DESTINO  = "optimistica.ind_dim_client_optimistica"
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
        col("client").alias("Client_Cd"),
        col("customername").alias("ClientName_Desc")
    ).distinct().filter(col("Client_Cd").isNotNull())

    max_id = spark.sql(f"SELECT COALESCE(MAX(Client_Id), 0) AS max_id FROM {TABLA_DESTINO}").collect()[0]['max_id']

    df_nuevo = df_nuevo.withColumn(
        "Client_Id", (row_number().over(Window.orderBy("Client_Cd")) + max_id).cast("integer")
    ).withColumn("Load_Process_Id", lit(load_process_id).cast("integer"))

    df_nuevo.createOrReplaceTempView("tmp_client")

    spark.sql(f"""
        MERGE INTO {TABLA_DESTINO} AS target
        USING tmp_client AS source
        ON target.Client_Cd = source.Client_Cd
        WHEN MATCHED THEN UPDATE SET
            ClientName_Desc = source.ClientName_Desc,
            Load_Process_Id = source.Load_Process_Id
        WHEN NOT MATCHED THEN
            INSERT (Client_Id, Client_Cd, ClientName_Desc, Load_Process_Id)
            VALUES (source.Client_Id, source.Client_Cd, source.ClientName_Desc, source.Load_Process_Id)
    """)

    logger.info(f"Carga OK - {TABLA_DESTINO} - load_process_id: {load_process_id}")

except Exception as e:
    logger.error("ERROR en carga DIM CLIENT Optimistica")
    logger.error(str(e))
    logger.error(traceback.format_exc())
    sys.exit(1)

finally:
    spark.stop()
