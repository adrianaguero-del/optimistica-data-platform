import sys
import logging
import traceback
from pyspark.sql import SparkSession

# ==================================
# Spark
# ==================================
spark = (
    SparkSession.builder
    .appName("Carga_FT_DISPATCH_Optimistica")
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
TABLA_CLEANSED        = "optimistica.colgdisptachs"
TABLA_DIM_TERMINAL    = "optimistica.ind_dim_terminal_optimistica"
TABLA_DIM_VEHICLE     = "optimistica.ind_dim_vehicle_optimistica"
TABLA_DIM_PRODUCT     = "optimistica.ind_dim_product_optimistica"
TABLA_DIM_CLIENT      = "optimistica.ind_dim_client_optimistica"
TABLA_DIM_BUSINESSUNIT= "optimistica.ind_dim_businessunit_optimistica"
TABLA_DIM_SCENARIO    = "optimistica.ind_dim_scenario_optimistica"
TABLA_DESTINO         = "optimistica.ind_ft_dispatch_optimistica"

load_process_id = int(sys.argv[1])
logger.info(f"load_process_id: {load_process_id}")

# ==================================
# Proceso principal
# ==================================
try:
    for tabla in [TABLA_CLEANSED, TABLA_DIM_TERMINAL, TABLA_DIM_VEHICLE, TABLA_DIM_PRODUCT,
                  TABLA_DIM_CLIENT, TABLA_DIM_BUSINESSUNIT, TABLA_DIM_SCENARIO, TABLA_DESTINO]:
        if not spark.catalog.tableExists(tabla):
            raise Exception(f"No existe tabla {tabla}")

    df_fact = spark.sql(f"""
        SELECT
            c._id AS Dispatch_Id,
            t.Terminal_Id,
            v.Vehicle_Id,
            p.Product_Id,
            cl.Client_Id,
            bu.BusinessUnit_Id,
            sc.Scenario_Id,
            c.travelnumber AS TravelNumber_Cd,
            c.dispatchnumber AS DispatchNumber_Cd,
            COALESCE(
                to_timestamp(c.departuredate, "yyyy-MM-dd'T'HH:mm:ss"),
                to_timestamp(c.departuredate, "yyyy-MM-dd'T'HH:mm:ss.SSSSSSS'Z'")
            ) AS Departure_Dttm,
            COALESCE(
                to_timestamp(c.arrivaldate, "yyyy-MM-dd'T'HH:mm:ss"),
                to_timestamp(c.arrivaldate, "yyyy-MM-dd'T'HH:mm:ss.SSSSSSS'Z'")
            ) AS Arrival_Dttm,
            CAST(c.volume AS DECIMAL(18,6)) AS Volume_Qty,
            CAST(c.quantityamount AS DECIMAL(18,6)) AS QuantityAmount_Qty,
            CAST(c.deleted AS BOOLEAN) AS Deleted_Ind,
            CAST(c.confirmed AS BOOLEAN) AS Confirmed_Ind,
            COALESCE(
                to_timestamp(c.dwdate, "yyyy-MM-dd'T'HH:mm:ss"),
                to_timestamp(c.dwdate, "yyyy-MM-dd'T'HH:mm:ss.SSSSSSS'Z'")
            ) AS Dw_Dttm,
            {load_process_id} AS Load_Process_Id
        FROM {TABLA_CLEANSED} c
        LEFT JOIN {TABLA_DIM_TERMINAL}     t  ON c.terminal     = t.Terminal_Cd
        LEFT JOIN {TABLA_DIM_VEHICLE}      v  ON c.vehicle      = v.Vehicle_Desc
        LEFT JOIN {TABLA_DIM_PRODUCT}      p  ON c.productcode  = p.Product_Cd
        LEFT JOIN {TABLA_DIM_CLIENT}       cl ON c.client       = cl.Client_Cd
        LEFT JOIN {TABLA_DIM_BUSINESSUNIT} bu ON c.businessunit = bu.BusinessUnit_Desc
        LEFT JOIN {TABLA_DIM_SCENARIO}     sc ON CAST(c.scenarioid AS INTEGER) = sc.Scenario_Cd
    """)

    df_fact.createOrReplaceTempView("tmp_fact_dispatch")

    spark.sql(f"""
        INSERT OVERWRITE {TABLA_DESTINO}
        SELECT * FROM tmp_fact_dispatch
    """)

    logger.info(f"Carga OK - {TABLA_DESTINO} - Registros: {df_fact.count()} - load_process_id: {load_process_id}")

except Exception as e:
    logger.error("ERROR en carga FT DISPATCH Optimistica")
    logger.error(str(e))
    logger.error(traceback.format_exc())
    sys.exit(1)

finally:
    spark.stop()
