#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# OPTIMISTICA - STG (Bronze) -> CLEANSED (Silver)
# Grano: una fila por round. Reconstruccion completa desde todo STG.
# Uso: spark-submit stg_to_silver.py <load_process_id>

import sys
import traceback

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


TABLA_ORIGEN = "optimistica.colgappoptimizationqueue_stg"
TABLA_DESTINO = "optimistica.colgappoptimizationqueue"

# Orden y tipos exactos del CREATE TABLE. INSERT OVERWRITE escribe por
# posicion, por eso se valida tambien el tipo.
# Iceberg mapea el TIMESTAMP de Hive a timestamp sin zona = timestamp_ntz.
SCHEMA_DESTINO_ESPERADO = [
    ("_id", "string"),
    ("round", "string"),
    ("scenario_id", "int"),
    ("scenario_code", "int"),
    ("scenario_name", "string"),
    ("scenario_context", "string"),
    ("scenario_description", "string"),
    ("scenario_horizonplanningdate_raw", "string"),
    ("startdate", "timestamp_ntz"),
    ("enddate", "timestamp_ntz"),
    ("timespent_raw", "string"),
    ("timespent_minutes", "decimal(18,6)"),
    ("duration_seconds", "decimal(18,3)"),
    ("host", "string"),
    ("status", "string"),
    ("scope", "string"),
    ("operationtype", "string"),
    ("checked", "boolean"),
    ("lastoptimizationusermongoid", "string"),
    ("scenarioattached_name", "string"),
    ("scenarioattached_comment", "string"),
    ("scenarioattached_horizonplanningdate", "timestamp_ntz"),
    ("scenarioattached_publishdate", "timestamp_ntz"),
    ("scenarioattached_published", "boolean"),
    ("scenarioattached_status", "string"),
    ("dwentitypk", "string"),
    ("dwdate", "timestamp_ntz"),
    ("batch_id", "timestamp_ntz"),
    ("load_process_id", "bigint"),
    ("silver_processed_at", "timestamp_ntz"),
]
COLUMNAS_DESTINO = [n for n, _ in SCHEMA_DESTINO_ESPERADO]

COLUMNAS_ORIGEN = [
    "_id", "checked", "dwdate", "dwentitypk", "enddate", "host",
    "lastoptimizationusermongoid", "operationtype", "round", "scenario_code",
    "scenario_context", "scenario_description", "scenario_horizonplanningdate",
    "scenario_id", "scenario_name", "scenarioattached_comment",
    "scenarioattached_horizonplanningdate", "scenarioattached_name",
    "scenarioattached_publishdate", "scenarioattached_published",
    "scenarioattached_status", "scope", "startdate", "status", "timespent",
    "batch_id",
]

# Dos documentos del mismo round pueden diferir solamente en identificadores y
# marcas tecnicas. Estos campos no forman parte de la equivalencia funcional
# confirmada por el equipo de origen.
COLUMNAS_TECNICAS_ROUND = {
    "_id",
    "dwdate",
    "dwentitypk",
    "batch_id",
    # En DEV replica dwdate y varia entre documentos equivalentes del mismo
    # round. Se conserva en el representante, pero no define su equivalencia.
    "scenario_horizonplanningdate",
}
COLUMNAS_FIRMA_DOCUMENTO = [
    c for c in COLUMNAS_ORIGEN if c not in {"_id", "batch_id"}
]
COLUMNAS_FIRMA_NEGOCIO = [
    c for c in COLUMNAS_ORIGEN if c not in COLUMNAS_TECNICAS_ROUND
]

FORMATOS_FECHA = [
    "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSX",
    "yyyy-MM-dd'T'HH:mm:ss.SSSSSSX",
    "yyyy-MM-dd'T'HH:mm:ss.SSSX",
    "yyyy-MM-dd'T'HH:mm:ssX",
    "yyyy-MM-dd'T'HH:mm:ss.SSSSSSS",
    "yyyy-MM-dd'T'HH:mm:ss.SSSSSS",
    "yyyy-MM-dd'T'HH:mm:ss.SSS",
    "yyyy-MM-dd'T'HH:mm:ss",
    "yyyy-MM-dd HH:mm:ss.SSS",
    "yyyy-MM-dd HH:mm:ss",
]

PATRON_TIMESPENT = r"^\d+:[0-5]\d:[0-5]\d(?:\.\d+)?$"

FECHAS = [
    ("startdate", "startdate_ts"),
    ("enddate", "enddate_ts"),
    ("dwdate", "dwdate_ts"),
    ("scenarioattached_horizonplanningdate", "scenarioattached_horizon_ts"),
    ("scenarioattached_publishdate", "scenarioattached_publish_ts"),
]


def log(msg):
    print(msg, flush=True)


def obtener_load_process_id() -> int:
    # Siempre viene del DAG Silver (Airflow -> CDE): permite rastrear una
    # corrida desde el orquestador hasta Silver y evita que un retry genere
    # otro valor.
    if len(sys.argv) != 2:
        raise RuntimeError(
            "Uso: spark-submit stg_to_silver.py <load_process_id>"
        )
    try:
        valor = int(sys.argv[1])
    except ValueError as exc:
        raise RuntimeError(
            "load_process_id debe ser numerico: %r" % sys.argv[1]
        ) from exc
    if valor <= 0:
        raise RuntimeError("load_process_id debe ser mayor que cero: %s" % valor)
    return valor


def crear_sesion() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("Optimistica_STG_to_CLEANSED")
        .enableHiveSupport()
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.iceberg.spark.SparkSessionCatalog",
        )
        .config("spark.sql.catalog.spark_catalog.type", "hive")
        .getOrCreate()
    )
    # timeZone: timestamp_ntz no guarda zona; sin UTC los valores quedan en la
    #   hora local del cluster.
    # timeParserPolicy: sin CORRECTED un formato que no matchea lanza excepcion
    #   en vez de NULL, y el coalesce de FORMATOS_FECHA muere en el primero.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    spark.sparkContext.setLogLevel("WARN")
    return spark


def esquema_de(df: DataFrame):
    return [
        (c.name.lower(), c.dataType.simpleString().lower())
        for c in df.schema.fields
    ]


def validar_contrato(real, etiqueta):
    if real == SCHEMA_DESTINO_ESPERADO:
        return
    for i in range(max(len(real), len(SCHEMA_DESTINO_ESPERADO))):
        a = real[i] if i < len(real) else None
        b = SCHEMA_DESTINO_ESPERADO[i] if i < len(SCHEMA_DESTINO_ESPERADO) else None
        if a != b:
            log("   pos %-3s %s=%-45s ESPERADO=%s" % (i, etiqueta, a, b))
    raise RuntimeError("%s no coincide con el contrato de Silver" % etiqueta)


def leer_stg(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_ORIGEN):
        raise RuntimeError("No existe %s" % TABLA_ORIGEN)

    # Los nombres de origen tienen mayusculas inconsistentes (DWDate,
    # Scenario_HorizonPlanningDate): normalizar evita falsos negativos.
    df = spark.table(TABLA_ORIGEN)
    df = df.toDF(*[c.lower() for c in df.columns])

    faltantes = sorted(set(COLUMNAS_ORIGEN) - set(df.columns))
    if faltantes:
        raise RuntimeError("Faltan columnas en %s: %s" % (TABLA_ORIGEN, faltantes))
    return df


def a_timestamp(col: str):
    valor = F.trim(F.col(col))
    return F.coalesce(*[F.to_timestamp(valor, f) for f in FORMATOS_FECHA])


def timespent_a_minutos(col: str):
    valor = F.trim(F.col(col))
    p = F.split(valor, ":")
    resultado = (
        p.getItem(0).cast("decimal(18,6)") * F.lit(60)
        + p.getItem(1).cast("decimal(18,6)")
        + p.getItem(2).cast("decimal(18,6)") / F.lit(60)
    )
    return (
        F.when(valor.rlike(PATRON_TIMESPENT), resultado)
        .otherwise(F.lit(None))
        .cast("decimal(18,6)")
    )


def firma_fila(columnas):
    # to_json y no concat_ws: concat_ws omite NULL y un separador podria
    # aparecer dentro de los campos de texto libre.
    valores = [F.col(c).cast("string") for c in columnas]
    return F.sha2(F.to_json(F.array(*valores)), 256)


def tipar(df: DataFrame) -> DataFrame:
    return (
        df
        # round es la clave funcional. Normalizar espacios antes de validar,
        # agrupar y escribir evita crear dos claves por diferencias invisibles.
        .withColumn("round", F.trim(F.col("round").cast("string")))
        .withColumn("startdate_ts", a_timestamp("startdate"))
        .withColumn("enddate_ts", a_timestamp("enddate"))
        .withColumn("dwdate_ts", a_timestamp("dwdate"))
        .withColumn("scenarioattached_horizon_ts",
                    a_timestamp("scenarioattached_horizonplanningdate"))
        .withColumn("scenarioattached_publish_ts",
                    a_timestamp("scenarioattached_publishdate"))
        .withColumn("timespent_minutes_calc", timespent_a_minutos("timespent"))
    )


def validar_datos(df: DataFrame) -> None:
    # Todas las validaciones en UNA sola agregacion: un recorrido de STG en
    # lugar de uno por control.
    def contar(cond, alias):
        return F.sum(F.when(cond, 1).otherwise(0)).alias(alias)

    expresiones = []
    for origen, ts in FECHAS:
        expresiones.append(contar(
            F.col(origen).isNotNull()
            & (F.trim(F.col(origen)) != "")
            & F.col(ts).isNull(),
            "np_" + origen,
        ))
    expresiones += [
        contar(F.col("dwdate_ts").isNull(), "dwdate_nulo"),
        contar(
            F.col("timespent").isNotNull()
            & (F.trim(F.col("timespent")) != "")
            & F.col("timespent_minutes_calc").isNull(),
            "timespent_invalido",
        ),
        contar(F.col("_id").isNull() | (F.trim(F.col("_id")) == ""), "sin_id"),
        contar(F.col("round").isNull() | (F.col("round") == ""), "sin_round"),
        contar(F.col("batch_id").isNull(), "sin_batch"),
        contar(F.col("enddate_ts") < F.col("startdate_ts"), "duracion_negativa"),
    ]

    r = df.agg(*expresiones).collect()[0]

    # Un valor no vacio que no parsea corta el job: un NULL silencioso es peor
    # que un job fallido (asi paso desapercibido el bug del Date Format).
    for origen, _ in FECHAS:
        n = r["np_" + origen]
        if n:
            raise RuntimeError(
                "%s: %s valores no vacios no se pudieron convertir a TIMESTAMP"
                % (origen, n)
            )

    if r["sin_id"]:
        raise RuntimeError("%s filas sin _id" % r["sin_id"])
    if r["sin_round"]:
        raise RuntimeError("%s filas sin round" % r["sin_round"])
    # batch_id es el primer criterio de seleccion: un NULL degradaria en
    # silencio a dwdate.
    if r["sin_batch"]:
        raise RuntimeError("%s filas sin batch_id" % r["sin_batch"])
    # dwdate ordena la seleccion entre capturas del mismo _id.
    if r["dwdate_nulo"]:
        raise RuntimeError("%s filas sin dwdate valido" % r["dwdate_nulo"])
    if r["timespent_invalido"]:
        raise RuntimeError(
            "%s valores timespent con formato invalido" % r["timespent_invalido"]
        )

    # No corta: el dato es el que es. Pero enddate < startdate indica fechas
    # invertidas o un problema de zona horaria.
    if r["duracion_negativa"]:
        log("AVISO: %s filas con enddate anterior a startdate"
            % r["duracion_negativa"])


def deduplicar_mismo_batch(df: DataFrame) -> DataFrame:
    df_f = df.withColumn(
        "_firma_documento",
        firma_fila(COLUMNAS_FIRMA_DOCUMENTO),
    )

    conflictos = (
        df_f.groupBy("_id", "batch_id")
        .agg(F.countDistinct("_firma_documento").alias("n"))
        .filter(F.col("n") > 1)
    )
    n = conflictos.count()
    if n > 0:
        for fila in conflictos.limit(10).collect():
            log("   conflicto -> %s" % fila)
        raise RuntimeError(
            "%s claves _id + batch_id con mas de una version distinta" % n
        )

    return (
        df_f
        .dropDuplicates(["_id", "batch_id", "_firma_documento"])
        .drop("_firma_documento")
    )


def validar_equivalencia_por_round(df: DataFrame) -> None:
    """Falla si un round contiene más de una versión funcional."""
    df_f = df.withColumn(
        "_firma_negocio",
        firma_fila(COLUMNAS_FIRMA_NEGOCIO),
    )
    conflictos = (
        df_f.groupBy("round")
        .agg(
            F.countDistinct("_firma_negocio").alias("versiones"),
            F.count(F.lit(1)).alias("documentos"),
        )
        .filter(F.col("versiones") > 1)
    )
    n = conflictos.count()
    if n > 0:
        for fila in conflictos.orderBy(F.col("versiones").desc()).limit(10).collect():
            log("   round conflictivo -> %s" % fila)
        raise RuntimeError(
            "%s round contienen mas de una version funcional" % n
        )


def informar_variacion_tecnica_por_round(df: DataFrame) -> None:
    """Expone variaciones técnicas excluidas de la equivalencia funcional.

    `scenario_horizonplanningdate` replica `dwdate` en la evidencia DEV y por
    eso no decide si dos documentos del mismo round son equivalentes. Aun así,
    no debe colapsarse en silencio: estas métricas dejan visible qué valor
    terminará resolviendo el orden determinístico del representante.
    """
    horizonte = F.coalesce(
        F.trim(F.col("scenario_horizonplanningdate").cast("string")),
        F.lit("__NULL__"),
    )
    dwdate = F.coalesce(
        F.trim(F.col("dwdate").cast("string")),
        F.lit("__NULL__"),
    )

    por_round = (
        df.groupBy("round")
        .agg(
            F.countDistinct(horizonte).alias("horizontes"),
            F.countDistinct(dwdate).alias("dwdates"),
        )
        .cache()
    )
    try:
        metricas = por_round.agg(
            F.sum(
                F.when(F.col("horizontes") > 1, 1).otherwise(0)
            ).alias("rounds_horizonte_variable"),
            F.sum(
                F.when(F.col("dwdates") > 1, 1).otherwise(0)
            ).alias("rounds_dwdate_variable"),
        ).collect()[0]

        horizonte_fila = F.trim(
            F.col("scenario_horizonplanningdate").cast("string")
        )
        dwdate_fila = F.trim(F.col("dwdate").cast("string"))
        diferencias = df.filter(
            ~horizonte_fila.eqNullSafe(dwdate_fila)
        ).count()

        log(
            "Rounds con scenario_horizon variable: %s"
            % (metricas["rounds_horizonte_variable"] or 0)
        )
        log(
            "Rounds con dwdate variable          : %s"
            % (metricas["rounds_dwdate_variable"] or 0)
        )
        log(
            "Filas scenario_horizon != dwdate (null-safe): %s"
            % diferencias
        )

        variables_horizonte = metricas["rounds_horizonte_variable"] or 0
        if variables_horizonte:
            log(
                "AVISO: scenario_horizonplanningdate varia dentro de %s "
                "round; Silver conservara el valor del representante"
                % variables_horizonte
            )
            for fila in (
                por_round.filter(F.col("horizontes") > 1)
                .orderBy(F.col("horizontes").desc())
                .limit(10)
                .collect()
            ):
                # Row se comporta como una tupla; envolverlo evita que el
                # operador % intente usar cada columna como un argumento.
                log("   variacion tecnica -> %s" % (fila,))
    finally:
        por_round.unpersist()


def seleccionar_por_round(df: DataFrame) -> DataFrame:
    # Aunque los documentos equivalentes permitan elegir cualquiera, un orden
    # total hace que reruns con el mismo STG conserven el representante. Una
    # captura posterior del round puede elegir un _id mas reciente por diseño.
    ventana = Window.partitionBy("round").orderBy(
        F.col("batch_id").desc_nulls_last(),
        F.col("dwdate_ts").desc_nulls_last(),
        F.col("_id").desc_nulls_last(),
    )
    return (
        df.withColumn("_rn", F.row_number().over(ventana))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def agregar_derivadas(df: DataFrame, load_process_id: int) -> DataFrame:
    # Las fechas se castean a timestamp_ntz: to_timestamp y current_timestamp
    # devuelven el tipo CON zona y la tabla espera el tipo SIN zona.
    return (
        df
        # scenario_horizonplanningdate replica dwdate en el origen (28.825 de
        # 28.825). Se conserva crudo para que no se use como fecha de negocio.
        .withColumn("scenario_horizonplanningdate_raw",
                    F.col("scenario_horizonplanningdate"))
        .withColumn("startdate", F.col("startdate_ts").cast("timestamp_ntz"))
        .withColumn("enddate", F.col("enddate_ts").cast("timestamp_ntz"))
        .withColumn("timespent_raw", F.col("timespent"))
        .withColumn("timespent_minutes",
                    F.col("timespent_minutes_calc").cast("decimal(18,6)"))
        # No equivale a timespent: miden cosas distintas.
        .withColumn(
            "duration_seconds",
            (F.col("enddate_ts").cast("double")
             - F.col("startdate_ts").cast("double")).cast("decimal(18,3)")
        )
        .withColumn("scenarioattached_horizonplanningdate",
                    F.col("scenarioattached_horizon_ts").cast("timestamp_ntz"))
        .withColumn("scenarioattached_publishdate",
                    F.col("scenarioattached_publish_ts").cast("timestamp_ntz"))
        .withColumn("dwdate", F.col("dwdate_ts").cast("timestamp_ntz"))
        .withColumn("batch_id", F.col("batch_id").cast("timestamp_ntz"))
        .withColumn("load_process_id", F.lit(load_process_id).cast("bigint"))
        .withColumn("silver_processed_at",
                    F.current_timestamp().cast("timestamp_ntz"))
        .select(*COLUMNAS_DESTINO)
    )


def escribir(spark: SparkSession, df: DataFrame) -> None:
    df.createOrReplaceTempView("tmp_optimistica_silver")
    cols = ", ".join("`%s`" % c for c in COLUMNAS_DESTINO)
    spark.sql(
        "INSERT OVERWRITE TABLE %s SELECT %s FROM tmp_optimistica_silver"
        % (TABLA_DESTINO, cols)
    )


def validar_resultado(spark: SparkSession, esperadas: int):
    # Relee desde el storage: si INSERT OVERWRITE se comportara como append,
    # aca se detecta.
    # Si esta validacion falla, el snapshot ya quedo confirmado. Revertir con:
    #   SELECT snapshot_id, committed_at FROM <tabla>.snapshots ORDER BY 2 DESC;
    #   CALL spark_catalog.system.rollback_to_snapshot('<tabla>', <snapshot>);
    df = spark.table(TABLA_DESTINO)
    round_ok = F.col("round").isNotNull() & (F.trim(F.col("round")) != "")

    r = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.countDistinct("_id").alias("ids"),
        F.countDistinct(F.when(round_ok, F.trim(F.col("round")))).alias("rounds"),
        F.sum(F.when(round_ok, 0).otherwise(1)).alias("sin_round"),
    ).collect()[0]

    if r["filas"] != esperadas:
        raise RuntimeError(
            "Escritas %s filas, esperadas %s" % (r["filas"], esperadas)
        )
    if r["sin_round"]:
        raise RuntimeError(
            "Silver contiene %s filas sin round" % r["sin_round"]
        )
    if r["rounds"] != r["filas"]:
        raise RuntimeError(
            "Silver no quedo con una fila por round: %s filas, %s rounds"
            % (r["filas"], r["rounds"])
        )
    # Cada representante debe seguir identificando un unico documento fuente.
    if r["ids"] != r["filas"]:
        raise RuntimeError(
            "Silver repite _id representantes: %s filas, %s ids"
            % (r["filas"], r["ids"])
        )
    return r["filas"], r["rounds"], r["sin_round"]


def main() -> int:
    spark = None
    cacheados = []

    try:
        load_process_id = obtener_load_process_id()
        spark = crear_sesion()

        log("=" * 60)
        log("OPTIMISTICA - STG TO CLEANSED")
        log("load_process_id : %s" % load_process_id)
        log("timeZone        : %s"
            % spark.conf.get("spark.sql.session.timeZone"))
        log("=" * 60)

        if not spark.catalog.tableExists(TABLA_DESTINO):
            raise RuntimeError("No existe %s" % TABLA_DESTINO)
        validar_contrato(esquema_de(spark.table(TABLA_DESTINO)), "TABLA")

        df_stg = leer_stg(spark)
        df_tipado = tipar(df_stg).cache()
        cacheados.append(df_tipado)

        filas_origen = df_tipado.count()
        log("Filas en STG    : %s" % filas_origen)

        # Silver se reconstruye desde TODO STG: vacia significa que nunca se
        # cargo o fue truncada, no que ayer no hubo corridas.
        if filas_origen == 0:
            raise RuntimeError("STG vacia. Se aborta sin modificar Silver.")

        validar_datos(df_tipado)

        df_dedup = deduplicar_mismo_batch(df_tipado).cache()
        cacheados.append(df_dedup)

        validar_equivalencia_por_round(df_dedup)
        informar_variacion_tecnica_por_round(df_dedup)

        df_por_round = seleccionar_por_round(df_dedup).cache()
        cacheados.append(df_por_round)

        rounds_origen = df_dedup.select("round").distinct().count()
        filas_por_round = df_por_round.count()
        log("Rounds distintos: %s" % rounds_origen)
        log("Colapsadas      : %s" % (df_dedup.count() - filas_por_round))

        if filas_por_round != rounds_origen:
            raise RuntimeError(
                "Seleccion por round no cerro: %s rounds contra %s filas"
                % (rounds_origen, filas_por_round)
            )

        df_final = agregar_derivadas(df_por_round, load_process_id).cache()
        cacheados.append(df_final)

        validar_contrato(esquema_de(df_final), "DATAFRAME")

        filas_salida = df_final.count()
        escribir(spark, df_final)
        filas, rounds, sin_round = validar_resultado(spark, filas_salida)

        log("=" * 60)
        log("CARGA SILVER OK")
        log("Filas en Silver : %s" % filas)
        log("Rounds distintos: %s" % rounds)
        log("Filas sin round : %s" % sin_round)
        log("=" * 60)
        return 0

    except Exception as exc:
        log("ERROR en la carga STG -> CLEANSED")
        log("%s" % exc)
        log(traceback.format_exc())
        return 1

    finally:
        for df in reversed(cacheados):
            try:
                df.unpersist()
            except Exception:
                pass
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    sys.exit(main())
