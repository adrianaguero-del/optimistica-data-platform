import sys
import logging
import traceback
from datetime import datetime, timedelta, timezone
 
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit
 
 
# ============================================================
# Alcance exclusivo
# Colección MongoDB:
#   colgappOptimizationQueue
#
# Landing:
#   optimistica.colgappoptimizationqueue_lnd
#
# Bronze / STG:
#   optimistica.colgappoptimizationqueue_stg
#
# Ejecución:
#   Sin argumentos:
#       procesa D-1 UTC
#
#   Con fecha explícita:
#       landing_to_stg.py 2026-07-20
# ============================================================
 
APP_NAME = "Optimistica_colgappOptimizationQueue_Landing_To_Bronze"
 
TABLA_LND = "optimistica.colgappoptimizationqueue_lnd"
TABLA_STG = "optimistica.colgappoptimizationqueue_stg"
 
FORMATO_FECHA = "%Y-%m-%d"
 
 
# ============================================================
# Spark
# ============================================================
def crear_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(APP_NAME)
        .enableHiveSupport()
        .getOrCreate()
    )
 
    spark.conf.set(
        "spark.sql.catalog.spark_catalog",
        "org.apache.iceberg.spark.SparkSessionCatalog"
    )
 
    spark.conf.set(
        "spark.sql.catalog.spark_catalog.type",
        "hive"
    )
 
    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )
 
    return spark
 
 
# ============================================================
# Fecha funcional / batch_id
# ============================================================
def resolver_dia_procesado() -> datetime:
    """
    Devuelve el día funcional normalizado a 00:00:00.
 
    - Sin argumentos: D-1 UTC.
    - Con argumento YYYY-MM-DD: utiliza esa fecha.
    """
    if len(sys.argv) > 2:
        raise ValueError(
            "Uso: landing_to_stg.py [YYYY-MM-DD]"
        )
 
    if len(sys.argv) == 2:
        try:
            return datetime.strptime(
                sys.argv[1],
                FORMATO_FECHA
            )
        except ValueError as exc:
            raise ValueError(
                f"Fecha inválida: {sys.argv[1]}. "
                "Formato esperado: YYYY-MM-DD"
            ) from exc
 
    fecha_d_1 = (
        datetime.now(timezone.utc) - timedelta(days=1)
    ).date()
 
    return datetime.combine(
        fecha_d_1,
        datetime.min.time()
    )
 
 
# ============================================================
# Validación de esquemas
# ============================================================
def validar_esquemas(df_lnd, df_stg) -> None:
    """
    Para esta primera versión se exige:
 
    Landing:
        25 columnas crudas.
 
    STG:
        mismas 25 columnas más batch_id.
 
    El orden original de Landing no importa porque luego
    las columnas se seleccionan en el orden de STG.
    """
    columnas_lnd = df_lnd.columns
    columnas_stg = df_stg.columns
 
    if "batch_id" not in columnas_stg:
        raise RuntimeError(
            "La tabla STG no contiene la columna batch_id."
        )
 
    columnas_stg_sin_batch = [
        nombre
        for nombre in columnas_stg
        if nombre != "batch_id"
    ]
 
    faltantes_en_lnd = [
        nombre
        for nombre in columnas_stg_sin_batch
        if nombre not in columnas_lnd
    ]
 
    extras_en_lnd = [
        nombre
        for nombre in columnas_lnd
        if nombre not in columnas_stg_sin_batch
    ]
 
    if faltantes_en_lnd:
        raise RuntimeError(
            "Landing no contiene columnas requeridas por STG: "
            f"{faltantes_en_lnd}"
        )
 
    if extras_en_lnd:
        raise RuntimeError(
            "Landing contiene columnas no esperadas para STG: "
            f"{extras_en_lnd}"
        )
 
 
# ============================================================
# Proceso principal
# ============================================================
def main() -> None:
    spark = crear_spark()
 
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s"
    )
 
    logger = logging.getLogger(APP_NAME)
 
    try:
        # ----------------------------------------------------
        # 1. Resolver fecha
        # ----------------------------------------------------
        dia_procesado = resolver_dia_procesado()
 
        batch_id_texto = dia_procesado.strftime(
            "%Y-%m-%d %H:%M:%S"
        )
 
        logger.info("Inicio Landing -> Bronze")
        logger.info("Colección: colgappOptimizationQueue")
        logger.info("Landing: %s", TABLA_LND)
        logger.info("STG: %s", TABLA_STG)
        logger.info("batch_id: %s", batch_id_texto)
 
        # ----------------------------------------------------
        # 2. Validar existencia de tablas
        # ----------------------------------------------------
        if not spark.catalog.tableExists(TABLA_LND):
            raise RuntimeError(
                f"No existe la tabla Landing: {TABLA_LND}"
            )
 
        if not spark.catalog.tableExists(TABLA_STG):
            raise RuntimeError(
                f"No existe la tabla STG: {TABLA_STG}"
            )
 
        # ----------------------------------------------------
        # 3. Leer tablas y validar esquema
        # ----------------------------------------------------
        df_lnd = spark.table(TABLA_LND)
        df_stg_actual = spark.table(TABLA_STG)
 
        validar_esquemas(
            df_lnd,
            df_stg_actual
        )
 
        count_lnd = df_lnd.count()
 
        if count_lnd == 0:
            raise RuntimeError(
                "Landing está vacía. "
                "No se modifica STG ni se trunca Landing."
            )
 
        logger.info(
            "Registros en Landing: %s",
            count_lnd
        )
 
        # ----------------------------------------------------
        # 4. Preparar DataFrame Bronze
        # Se conserva el dato crudo y solo se agrega batch_id.
        # ----------------------------------------------------
        columnas_stg = df_stg_actual.columns
 
        columnas_stg_sin_batch = [
            nombre
            for nombre in columnas_stg
            if nombre != "batch_id"
        ]
 
        df_bronze = (
            df_lnd
            .select(*columnas_stg_sin_batch)
            .withColumn(
                "batch_id",
                lit(batch_id_texto).cast("timestamp")
            )
            .select(*columnas_stg)
        )
 
        logger.info(
            "DataFrame Bronze preparado para batch_id=%s",
            batch_id_texto
        )
 
        # ----------------------------------------------------
        # 5. Reemplazar únicamente la partición del día
        # ----------------------------------------------------
        logger.info(
            "Ejecutando overwritePartitions para batch_id=%s",
            batch_id_texto
        )
 
        df_bronze.writeTo(
            TABLA_STG
        ).overwritePartitions()
 
        # ----------------------------------------------------
        # 6. Validar por conteo total del lote
        # ----------------------------------------------------
        filtro_batch = (
            col("batch_id")
            == lit(batch_id_texto).cast("timestamp")
        )
 
        count_stg_batch = (
            spark.table(TABLA_STG)
            .filter(filtro_batch)
            .count()
        )
 
        logger.info(
            "Conteo Landing=%s | STG batch=%s",
            count_lnd,
            count_stg_batch
        )
 
        if count_stg_batch != count_lnd:
            raise RuntimeError(
                "No coinciden los conteos. "
                f"Landing={count_lnd}, "
                f"STG={count_stg_batch}. "
                "Landing NO se trunca."
            )
 
        logger.info(
            "Validación de conteo STG OK: %s registros",
            count_stg_batch
        )
 
        # ----------------------------------------------------
        # 7. Truncar Landing solo después de validar STG
        # ----------------------------------------------------
        logger.info(
            "Ejecutando TRUNCATE TABLE sobre %s",
            TABLA_LND
        )
 
        spark.sql(
            f"TRUNCATE TABLE {TABLA_LND}"
        )
 
        count_lnd_final = (
            spark.table(TABLA_LND)
            .count()
        )
 
        if count_lnd_final != 0:
            raise RuntimeError(
                "Landing no quedó vacía después del TRUNCATE. "
                f"Registros restantes={count_lnd_final}"
            )
 
        logger.info(
            "Landing truncada y validada"
        )
 
        logger.info(
            "Proceso finalizado correctamente. "
            "batch_id=%s, registros=%s",
            batch_id_texto,
            count_stg_batch
        )
 
    except Exception as exc:
        logger.error(
            "ERROR en Landing -> Bronze"
        )
        logger.error(
            str(exc)
        )
        logger.error(
            traceback.format_exc()
        )
        sys.exit(1)
 
    finally:
        spark.stop()
 
 
if __name__ == "__main__":
    main()
