import sys
import logging
import traceback
from datetime import datetime
from pyspark.sql import SparkSession

# ==================================
# Spark
# ==================================
spark = (
    SparkSession.builder
    .appName("Carga_FT_OPTIMIZATION_QUEUE_Optimistica")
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
TABLA_CLEANSED         = "optimistica.colgappoptimizationqueue"
TABLA_DIM_SCENARIO     = "optimistica.ind_dim_scenario_optimistica"
TABLA_DIM_SCENATTACHED = "optimistica.ind_dim_scenarioattached_optimistica"
TABLA_DIM_SCOPE        = "optimistica.ind_dim_scope_optimistica"
TABLA_DIM_HOST         = "optimistica.ind_dim_host_optimistica"
TABLA_DIM_STATUS       = "optimistica.ind_dim_status_optimistica"
TABLA_DESTINO          = "optimistica.ind_ft_optimization_queue_optimistica"

load_process_id = int(sys.argv[1])
logger.info(f"load_process_id: {load_process_id}")

# ==================================
# Proceso principal
# ==================================
try:
    for tabla in [TABLA_CLEANSED, TABLA_DIM_SCENARIO, TABLA_DIM_SCENATTACHED,
                  TABLA_DIM_SCOPE, TABLA_DIM_HOST, TABLA_DIM_STATUS, TABLA_DESTINO]:
        if not spark.catalog.tableExists(tabla):
            raise Exception(f"No existe tabla {tabla}")

    df_fact = spark.sql(f"""
        SELECT
            c._id AS Optimization_Queue_Id,
            sc.Scenario_Id,
            sa.Scenarioattached_Id,
            sp.Scope_Id,
            h.Host_Id,
            st.Status_Id,
            c.operationtype AS Operation_Type_Cd,
            c.round AS Round_Cd,
            c.checked AS Checked_Ind,
            COALESCE(
                to_timestamp(c.startdate, "yyyy-MM-dd'T'HH:mm:ss"),
                to_timestamp(c.startdate, "yyyy-MM-dd'T'HH:mm:ss.SSSSSSS'Z'")
            ) AS Fecha_Inicial_Dttm,
            COALESCE(
                to_timestamp(c.enddate, "yyyy-MM-dd'T'HH:mm:ss"),
                to_timestamp(c.enddate, "yyyy-MM-dd'T'HH:mm:ss.SSSSSSS'Z'")
            ) AS Fecha_Final_Dttm,
            CAST(c.timespent AS DECIMAL(18,6)) AS Timespent_Qty,
            c.lastoptimizationusermongoid AS Last_Optimization_User_Cd,
            COALESCE(
                to_timestamp(c.dwdate, "yyyy-MM-dd'T'HH:mm:ss"),
                to_timestamp(c.dwdate, "yyyy-MM-dd'T'HH:mm:ss.SSSSSSS'Z'")
            ) AS Dw_Dttm,
            {load_process_id} AS Load_Process_Id
        FROM {TABLA_CLEANSED} c
        LEFT JOIN {TABLA_DIM_SCENARIO}     sc ON c.scenario_id          = sc.Scenario_Cd
        LEFT JOIN {TABLA_DIM_SCENATTACHED} sa ON c.scenarioattached_name = sa.Scenarioattached_Name_Desc
        LEFT JOIN {TABLA_DIM_SCOPE}        sp ON c.scope                 = sp.Scope_Desc
        LEFT JOIN {TABLA_DIM_HOST}          h ON c.host                  = h.Host_Desc
        LEFT JOIN {TABLA_DIM_STATUS}       st ON c.status                = st.Status_Desc
    """)

    df_fact.createOrReplaceTempView("tmp_fact")

    spark.sql(f"""
        INSERT OVERWRITE {TABLA_DESTINO}
        SELECT * FROM tmp_fact
    """)

    logger.info(f"Carga OK - {TABLA_DESTINO} - Registros: {df_fact.count()} - load_process_id: {load_process_id}")

except Exception as e:
    logger.error("ERROR en carga FT OPTIMIZATION QUEUE Optimistica")
    logger.error(str(e))
    logger.error(traceback.format_exc())
    sys.exit(1)

finally:
    spark.stop()
