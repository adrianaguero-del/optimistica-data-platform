#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Carga insert-only de optimistica.ind_dim_host_optimistica."""

import sys
import traceback
from typing import Dict, List, Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

TABLA_ORIGEN = "optimistica.colgappoptimizationqueue"
TABLA_DESTINO = "optimistica.ind_dim_host_optimistica"

CONTRATO_ORIGEN: Dict[str, Tuple[str, ...]] = {"host": ("string",)}
CONTRATO_DESTINO = [
    ("host_id", ("int",)),
    ("host_desc", ("string",)),
    ("load_process_id", ("bigint",)),
]

DESCONOCIDO_ID = -1
DESCONOCIDO_TEXTO = "N/A"
MAX_INT = 2_147_483_647


def log(mensaje: str) -> None:
    print(mensaje, flush=True)


def obtener_load_process_id() -> int:
    if len(sys.argv) != 2:
        raise RuntimeError(
            "Uso: spark-submit dim_host.py <load_process_id>"
        )
    try:
        valor = int(sys.argv[1])
    except ValueError as exc:
        raise RuntimeError("load_process_id debe ser numérico") from exc
    if valor <= 0:
        raise RuntimeError("load_process_id debe ser mayor que cero")
    return valor


def crear_sesion() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("Optimistica_Gold_DIM_HOST")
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


def esquema_de(df: DataFrame) -> List[Tuple[str, str]]:
    return [
        (campo.name.lower(), campo.dataType.simpleString().lower())
        for campo in df.schema.fields
    ]


def normalizar_columnas(df: DataFrame) -> DataFrame:
    return df.toDF(*[columna.lower() for columna in df.columns])


def validar_contrato_origen(df: DataFrame) -> None:
    tipos = dict(esquema_de(df))
    errores = []
    for columna, admitidos in CONTRATO_ORIGEN.items():
        if columna not in tipos:
            errores.append(f"falta {columna}")
        elif tipos[columna] not in admitidos:
            errores.append(
                f"{columna} es {tipos[columna]}; se esperaba {' o '.join(admitidos)}"
            )
    if errores:
        raise RuntimeError("Contrato origen inválido: " + "; ".join(errores))


def validar_contrato_destino(spark: SparkSession) -> None:
    real = esquema_de(spark.table(TABLA_DESTINO))
    nombres_reales = [nombre for nombre, _ in real]
    nombres_esperados = [nombre for nombre, _ in CONTRATO_DESTINO]
    errores = []

    if nombres_reales != nombres_esperados:
        errores.append("columnas u orden distintos")
    else:
        tipos = dict(real)
        for columna, admitidos in CONTRATO_DESTINO:
            if tipos[columna] not in admitidos:
                errores.append(
                    f"{columna} es {tipos[columna]}; se esperaba {' o '.join(admitidos)}"
                )

    if errores:
        log(f"Esquema real: {real}")
        log(f"Contrato esperado: {CONTRATO_DESTINO}")
        raise RuntimeError("Contrato destino inválido: " + "; ".join(errores))


def leer_catalogo(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_ORIGEN):
        raise RuntimeError(f"No existe {TABLA_ORIGEN}")

    df = normalizar_columnas(spark.table(TABLA_ORIGEN))
    validar_contrato_origen(df)

    preparado = df.select(F.trim(F.col("host")).alias("host_desc"))
    metricas = preparado.agg(
        F.count("*").alias("filas"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("host_desc").isNull() | (F.col("host_desc") == ""),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("sin_host"),
        F.coalesce(
            F.sum(
                F.when(F.col("host_desc") == DESCONOCIDO_TEXTO, 1).otherwise(0)
            ),
            F.lit(0),
        ).alias("colisiones_na"),
    ).collect()[0]

    log(f"Filas leídas de Silver          : {metricas['filas']}")
    log(f"Filas sin Host                  : {metricas['sin_host']}")

    if metricas["colisiones_na"]:
        raise RuntimeError(
            f"{metricas['colisiones_na']} filas usan el valor reservado N/A"
        )

    return (
        preparado.filter(
            F.col("host_desc").isNotNull() & (F.col("host_desc") != "")
        )
        .dropDuplicates(["host_desc"])
    )


def leer_y_validar_destino(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_DESTINO):
        raise RuntimeError(f"No existe {TABLA_DESTINO}")

    validar_contrato_destino(spark)
    df = spark.table(TABLA_DESTINO).select(
        "host_id", "host_desc", "load_process_id"
    )

    metricas = df.agg(
        F.count("*").alias("filas"),
        F.countDistinct("host_id").alias("ids"),
        F.countDistinct("host_desc").alias("hosts"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("host_id").isNull()
                    | F.col("host_desc").isNull()
                    | (F.trim(F.col("host_desc")) == "")
                    | F.col("load_process_id").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("invalidas"),
        F.coalesce(
            F.sum(F.when(F.col("host_id") == DESCONOCIDO_ID, 1).otherwise(0)),
            F.lit(0),
        ).alias("desconocidos"),
        F.coalesce(
            F.sum(
                F.when(
                    (F.col("host_id") != DESCONOCIDO_ID)
                    & (F.col("host_id") <= 0),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("ids_invalidos"),
    ).collect()[0]

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError("host_id duplicados")
    if metricas["hosts"] != metricas["filas"]:
        raise RuntimeError("host_desc duplicados")
    if metricas["invalidas"]:
        raise RuntimeError("La dimensión contiene valores nulos o vacíos")
    if metricas["desconocidos"] > 1:
        raise RuntimeError("Hay más de un miembro desconocido")
    if metricas["ids_invalidos"]:
        raise RuntimeError("Hay IDs no positivos distintos de -1")

    fila_desconocida = (
        df.filter(F.col("host_id") == DESCONOCIDO_ID).limit(1).collect()
    )
    if fila_desconocida and fila_desconocida[0]["host_desc"] != DESCONOCIDO_TEXTO:
        raise RuntimeError("El miembro desconocido no contiene N/A")

    return df


def asegurar_desconocido(
    spark: SparkSession,
    destino: DataFrame,
    load_process_id: int,
) -> bool:
    existe = (
        destino.filter(F.col("host_id") == DESCONOCIDO_ID).limit(1).count()
    )
    if existe:
        log("Miembro desconocido             : ya existe")
        return False

    schema = StructType(
        [
            StructField("host_id", IntegerType(), False),
            StructField("host_desc", StringType(), False),
            StructField("load_process_id", LongType(), False),
        ]
    )
    fila = spark.createDataFrame(
        [(DESCONOCIDO_ID, DESCONOCIDO_TEXTO, load_process_id)],
        schema=schema,
    )
    fila.writeTo(TABLA_DESTINO).append()
    spark.catalog.refreshTable(TABLA_DESTINO)
    log("Miembro desconocido             : insertado")
    return True


def preparar_nuevos(
    catalogo: DataFrame,
    destino: DataFrame,
    load_process_id: int,
):
    nuevos = catalogo.join(
        destino.select("host_desc"), on="host_desc", how="left_anti"
    )
    cantidad = nuevos.count()

    max_id = (
        destino.filter(F.col("host_id") > 0)
        .agg(F.coalesce(F.max("host_id"), F.lit(0)).alias("max_id"))
        .collect()[0]["max_id"]
    )
    if max_id + cantidad > MAX_INT:
        raise RuntimeError("La asignación de host_id excede INT")

    nuevos_con_id = (
        nuevos.withColumn(
            "host_id",
            (
                F.row_number().over(Window.orderBy("host_desc"))
                + F.lit(max_id)
            ).cast("int"),
        )
        .withColumn("load_process_id", F.lit(load_process_id).cast("bigint"))
        .select("host_id", "host_desc", "load_process_id")
    )
    return nuevos_con_id, cantidad


def validar_resultado(spark: SparkSession, catalogo: DataFrame) -> None:
    spark.catalog.refreshTable(TABLA_DESTINO)
    destino = leer_y_validar_destino(spark)

    if destino.filter(F.col("host_id") == DESCONOCIDO_ID).count() != 1:
        raise RuntimeError("Debe existir exactamente un miembro desconocido")

    faltantes = catalogo.join(
        destino.select("host_desc"), on="host_desc", how="left_anti"
    ).count()
    if faltantes:
        raise RuntimeError(f"{faltantes} hosts no quedaron en la dimensión")

    log(f"Filas finales en dimensión      : {destino.count()}")


def main() -> int:
    spark = None
    cacheados = []
    try:
        load_process_id = obtener_load_process_id()
        spark = crear_sesion()

        log("=" * 68)
        log("OPTIMISTICA - GOLD - DIM HOST")
        log(f"load_process_id: {load_process_id}")
        log("=" * 68)

        catalogo = leer_catalogo(spark).cache()
        cacheados.append(catalogo)
        log(f"Hosts distintos                 : {catalogo.count()}")

        destino = leer_y_validar_destino(spark).cache()
        cacheados.append(destino)

        if asegurar_desconocido(spark, destino, load_process_id):
            destino.unpersist()
            cacheados.remove(destino)
            spark.catalog.refreshTable(TABLA_DESTINO)
            destino = leer_y_validar_destino(spark).cache()
            cacheados.append(destino)

        nuevos, cantidad = preparar_nuevos(
            catalogo, destino, load_process_id
        )
        nuevos = nuevos.cache()
        cacheados.append(nuevos)
        log(f"Hosts nuevos                    : {cantidad}")

        if cantidad:
            nuevos.writeTo(TABLA_DESTINO).append()
        else:
            log("Sin hosts nuevos. No se escribe.")

        validar_resultado(spark, catalogo)
        log("CARGA DIM HOST OK")
        return 0

    except Exception as exc:
        log("ERROR en carga DIM HOST")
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
