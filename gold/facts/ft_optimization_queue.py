#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Construye la fact Gold de Optimization Queue.

Grano: una fila por ``Silver.round``.
``optimization_queue_id`` conserva el ``_id`` representante para trazabilidad.

Uso:
    spark-submit ft_optimization_queue.py <load_process_id>
"""

import sys
import traceback
from typing import List, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


ORIGEN = "optimistica.colgappoptimizationqueue"
DESTINO = "optimistica.ind_ft_optimization_queue_optimistica"
DESCONOCIDO_ID = -1

CONTRATO_DESTINO = (
    ("optimization_queue_id", ("string",)),
    ("scenario_id", ("int",)),
    ("scenarioattached_id", ("int",)),
    ("scope_id", ("int",)),
    ("host_id", ("int",)),
    ("status_id", ("int",)),
    ("operation_type_cd", ("string",)),
    ("round_cd", ("string",)),
    ("checked_ind", ("boolean",)),
    ("fecha_inicial_dttm", ("timestamp", "timestamp_ntz")),
    ("fecha_final_dttm", ("timestamp", "timestamp_ntz")),
    ("scenario_horizon_planning_dttm", ("timestamp", "timestamp_ntz")),
    (
        "scenarioattached_horizon_planning_dttm",
        ("timestamp", "timestamp_ntz"),
    ),
    ("timespent_qty", ("decimal(18,6)",)),
    ("last_optimization_user_cd", ("string",)),
    ("dw_dttm", ("timestamp", "timestamp_ntz")),
    ("dw_entity_pk_cd", ("string",)),
    ("load_process_id", ("bigint",)),
)

# nombre, tabla, ID sustituto, clave natural de dimensión,
# clave natural preparada desde Silver y tipo de la clave natural.
DIMENSIONES: Tuple[Tuple[str, str, str, str, str, str], ...] = (
    (
        "scenario",
        "optimistica.ind_dim_scenario_optimistica",
        "scenario_id",
        "scenario_cd",
        "_scenario_nk",
        "int",
    ),
    (
        "scenarioattached",
        "optimistica.ind_dim_scenarioattached_optimistica",
        "scenarioattached_id",
        "scenarioattached_name_desc",
        "_scenarioattached_nk",
        "string",
    ),
    (
        "scope",
        "optimistica.ind_dim_scope_optimistica",
        "scope_id",
        "scope_desc",
        "_scope_nk",
        "string",
    ),
    (
        "host",
        "optimistica.ind_dim_host_optimistica",
        "host_id",
        "host_desc",
        "_host_nk",
        "string",
    ),
    (
        "status",
        "optimistica.ind_dim_status_optimistica",
        "status_id",
        "status_desc",
        "_status_nk",
        "string",
    ),
)


def log(mensaje: str) -> None:
    print(mensaje, flush=True)


def crear_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("Optimistica_Gold_FT_OPTIMIZATION_QUEUE")
        .enableHiveSupport()
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.iceberg.spark.SparkSessionCatalog",
        )
        .config("spark.sql.catalog.spark_catalog.type", "hive")
        .getOrCreate()
    )
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    spark.sparkContext.setLogLevel("WARN")
    return spark


def obtener_load_process_id() -> int:
    if len(sys.argv) != 2:
        raise RuntimeError(
            "Uso: spark-submit ft_optimization_queue.py <load_process_id>"
        )

    try:
        valor = int(sys.argv[1])
    except ValueError as exc:
        raise RuntimeError("load_process_id debe ser numérico") from exc

    if valor <= 0:
        raise RuntimeError("load_process_id debe ser mayor que cero")
    return valor


def texto(nombre: str):
    """Normaliza una clave textual; blanco se trata como NULL."""
    valor = F.trim(F.col(nombre).cast("string"))
    return F.when(valor == "", F.lit(None).cast("string")).otherwise(valor)


def validar_contrato_destino(spark: SparkSession) -> None:
    """Valida por metadata las 18 columnas y sus tipos; no escanea datos."""
    real = [
        (campo.name.lower(), campo.dataType.simpleString().lower())
        for campo in spark.table(DESTINO).schema.fields
    ]
    esperadas = [nombre for nombre, _ in CONTRATO_DESTINO]

    if [nombre for nombre, _ in real] != esperadas:
        raise RuntimeError("La tabla Gold no tiene las 18 columnas esperadas")

    tipos = dict(real)
    errores = [
        "%s=%s" % (nombre, tipos[nombre])
        for nombre, admitidos in CONTRATO_DESTINO
        if tipos[nombre] not in admitidos
    ]
    if errores:
        raise RuntimeError("Tipos incompatibles en Gold: %s" % ", ".join(errores))


def cargar_origen(spark: SparkSession) -> DataFrame:
    """Selecciona y tipa únicamente las columnas que consume la fact."""
    silver = spark.table(ORIGEN)
    silver = silver.toDF(*(columna.lower() for columna in silver.columns))

    horizonte_raw = texto("scenario_horizonplanningdate_raw")

    origen = silver.select(
        texto("_id").alias("optimization_queue_id"),
        F.col("scenario_id").cast("int").alias("_scenario_nk"),
        texto("scenarioattached_name").alias("_scenarioattached_nk"),
        texto("scope").alias("_scope_nk"),
        texto("host").alias("_host_nk"),
        texto("status").alias("_status_nk"),
        texto("operationtype").alias("operation_type_cd"),
        texto("round").alias("round_cd"),
        F.col("checked").cast("boolean").alias("checked_ind"),
        F.col("startdate").cast("timestamp").alias("fecha_inicial_dttm"),
        F.col("enddate").cast("timestamp").alias("fecha_final_dttm"),
        horizonte_raw.alias("_scenario_horizon_raw"),
        horizonte_raw.cast("timestamp").alias(
            "scenario_horizon_planning_dttm"
        ),
        F.col("scenarioattached_horizonplanningdate")
        .cast("timestamp")
        .alias("scenarioattached_horizon_planning_dttm"),
        F.col("timespent_minutes")
        .cast("decimal(18,6)")
        .alias("timespent_qty"),
        texto("lastoptimizationusermongoid").alias(
            "last_optimization_user_cd"
        ),
        F.col("dwdate").cast("timestamp").alias("dw_dttm"),
        texto("dwentitypk").alias("dw_entity_pk_cd"),
    )

    metricas = origen.agg(
        F.count("*").alias("filas"),
        F.countDistinct("round_cd").alias("rounds"),
        F.countDistinct("optimization_queue_id").alias("ids"),
        F.count(F.when(F.col("round_cd").isNull(), 1)).alias("rounds_nulos"),
        F.count(
            F.when(
                F.col("_scenario_horizon_raw").isNotNull()
                & F.col("scenario_horizon_planning_dttm").isNull(),
                1,
            )
        ).alias("horizontes_invalidos"),
    ).first()

    if metricas["filas"] == 0:
        raise RuntimeError("Silver vacía: no se sobrescribe Gold")
    if metricas["rounds_nulos"] or metricas["rounds"] != metricas["filas"]:
        raise RuntimeError("Silver no contiene una fila válida por round")
    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError("Silver repite _id representantes")
    if metricas["horizontes_invalidos"]:
        raise RuntimeError(
            "%s valores de scenario_horizonplanningdate_raw son inválidos"
            % metricas["horizontes_invalidos"]
        )

    log(
        "Silver: %s filas, %s rounds"
        % (metricas["filas"], metricas["rounds"])
    )
    return origen


def cargar_dimension(
    spark: SparkSession,
    spec: Tuple[str, str, str, str, str, str],
) -> DataFrame:
    """Prepara las dos columnas necesarias para resolver una dimensión."""
    nombre, tabla, columna_id, columna_nk, _, tipo_nk = spec
    dimension = spark.table(tabla)
    dimension = dimension.toDF(
        *(columna.lower() for columna in dimension.columns)
    )

    desconocidos = (
        dimension.filter(
            F.col(columna_id).cast("int") == F.lit(DESCONOCIDO_ID)
        )
        .limit(2)
        .count()
    )
    if desconocidos != 1:
        raise RuntimeError("%s debe contener exactamente un ID -1" % tabla)

    nk = (
        texto(columna_nk)
        if tipo_nk == "string"
        else F.col(columna_nk).cast(tipo_nk)
    )

    return dimension.select(
        F.col(columna_id).cast("int").alias("_%s_id" % nombre),
        nk.alias("_%s_nk_dim" % nombre),
    )


def resolver_dimensiones(
    spark: SparkSession,
    origen: DataFrame,
    load_process_id: int,
) -> DataFrame:
    """Resuelve las cinco FK y falla si una clave informada no existe."""
    unido = origen

    for spec in DIMENSIONES:
        nombre, _, _, _, source_nk, _ = spec
        dimension = cargar_dimension(spark, spec)
        unido = unido.join(
            dimension,
            unido[source_nk] == dimension["_%s_nk_dim" % nombre],
            "left",
        )

    conflictos = unido.agg(
        *[
            F.count(
                F.when(
                    F.col(source_nk).isNotNull()
                    & F.col("_%s_id" % nombre).isNull(),
                    1,
                )
            ).alias(nombre)
            for nombre, _, _, _, source_nk, _ in DIMENSIONES
        ]
    ).first().asDict()
    conflictos = {
        nombre: valor for nombre, valor in conflictos.items() if valor
    }

    if conflictos:
        raise RuntimeError("Claves informadas sin dimensión: %s" % conflictos)

    columnas_fk = [
        F.coalesce(
            F.col("_%s_id" % nombre),
            F.lit(DESCONOCIDO_ID),
        )
        .cast("int")
        .alias(columna_id)
        for nombre, _, columna_id, _, _, _ in DIMENSIONES
    ]

    return unido.select(
        "optimization_queue_id",
        *columnas_fk,
        "operation_type_cd",
        "round_cd",
        "checked_ind",
        "fecha_inicial_dttm",
        "fecha_final_dttm",
        "scenario_horizon_planning_dttm",
        "scenarioattached_horizon_planning_dttm",
        "timespent_qty",
        "last_optimization_user_cd",
        "dw_dttm",
        "dw_entity_pk_cd",
        F.lit(load_process_id).cast("bigint").alias("load_process_id"),
    )


def validar_fact(fact: DataFrame, filas_origen: int) -> int:
    """Comprueba que los joins no alteraron el grano."""
    metricas = fact.agg(
        F.count("*").alias("filas"),
        F.countDistinct("round_cd").alias("rounds"),
    ).first()

    if metricas["filas"] != filas_origen:
        raise RuntimeError(
            "Los joins alteraron el grano: origen=%s fact=%s"
            % (filas_origen, metricas["filas"])
        )
    if metricas["rounds"] != metricas["filas"]:
        raise RuntimeError("La fact preparada no contiene una fila por round")
    return metricas["filas"]


def escribir_y_validar(
    spark: SparkSession,
    fact: DataFrame,
    filas_esperadas: int,
    load_process_id: int,
) -> None:
    """Reemplaza la fact y verifica el resultado mínimo del commit."""
    fact.writeTo(DESTINO).overwrite(F.lit(True))
    spark.catalog.refreshTable(DESTINO)

    destino = spark.table(DESTINO)
    metricas = destino.agg(
        F.count("*").alias("filas"),
        F.countDistinct("round_cd").alias("rounds"),
        F.min("load_process_id").alias("load_min"),
        F.max("load_process_id").alias("load_max"),
    ).first()

    if metricas["filas"] != filas_esperadas:
        raise RuntimeError(
            "Conteo final distinto: esperado=%s destino=%s"
            % (filas_esperadas, metricas["filas"])
        )
    if metricas["rounds"] != metricas["filas"]:
        raise RuntimeError("round_cd no es único en Gold")
    if (
        metricas["load_min"] != load_process_id
        or metricas["load_max"] != load_process_id
    ):
        raise RuntimeError("El overwrite no reemplazó completamente la carga")

    log(
        "Gold: %s filas, %s rounds, load_process_id=%s"
        % (metricas["filas"], metricas["rounds"], load_process_id)
    )


def main() -> int:
    spark = None
    cacheados: List[DataFrame] = []

    try:
        load_process_id = obtener_load_process_id()
        spark = crear_spark()
        validar_contrato_destino(spark)

        log("=" * 64)
        log("OPTIMISTICA - GOLD - FT OPTIMIZATION QUEUE")
        log("Grano: una fila por Silver.round")
        log("load_process_id: %s" % load_process_id)
        log("=" * 64)

        origen = cargar_origen(spark).cache()
        cacheados.append(origen)
        filas_origen = origen.count()

        fact = resolver_dimensiones(spark, origen, load_process_id).cache()
        cacheados.append(fact)
        filas_fact = validar_fact(fact, filas_origen)

        escribir_y_validar(spark, fact, filas_fact, load_process_id)
        log("CARGA FT OPTIMIZATION QUEUE OK")
        return 0

    except Exception as exc:
        log("ERROR en carga FT OPTIMIZATION QUEUE")
        log(str(exc))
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
