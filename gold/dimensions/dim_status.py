#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# OPTIMISTICA - GOLD - DIM STATUS
# Uso: spark-submit dim_status.py <load_process_id>

import sys
import traceback
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

TABLA_ORIGEN = "optimistica.colgappoptimizationqueue"
TABLA_DESTINO = "optimistica.ind_dim_status_optimistica"

DESCONOCIDO_ID = -1
DESCONOCIDO_TEXTO = "N/A"
MAX_INT = 2_147_483_647

CONTRATO_DESTINO = [
    ("status_id", ("int",)),
    ("status_desc", ("string",)),
    ("load_process_id", ("bigint",)),
]


def log(mensaje):
    print(mensaje, flush=True)


def esquema(df):
    return [
        (campo.name.lower(), campo.dataType.simpleString().lower())
        for campo in df.schema.fields
    ]


def obtener_load_process_id():
    if len(sys.argv) != 2:
        raise RuntimeError(
            "Uso: spark-submit dim_status.py "
            "<load_process_id>"
        )

    try:
        valor = int(sys.argv[1])
    except ValueError as exc:
        raise RuntimeError(
            "load_process_id debe ser numérico"
        ) from exc

    if valor <= 0:
        raise RuntimeError(
            "load_process_id debe ser mayor que cero"
        )

    return valor


def crear_spark():
    spark = (
        SparkSession.builder
        .appName("Optimistica_Gold_DIM_STATUS")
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


def validar_destino(spark):
    if not spark.catalog.tableExists(TABLA_DESTINO):
        raise RuntimeError("No existe %s" % TABLA_DESTINO)

    real = esquema(spark.table(TABLA_DESTINO))
    nombres_reales = [nombre for nombre, _ in real]
    nombres_esperados = [
        nombre for nombre, _ in CONTRATO_DESTINO
    ]

    errores = []

    if nombres_reales != nombres_esperados:
        errores.append("columnas u orden distintos")
    else:
        tipos = dict(real)

        for columna, admitidos in CONTRATO_DESTINO:
            if tipos[columna] not in admitidos:
                errores.append(
                    "%s es %s; se esperaba %s"
                    % (
                        columna,
                        tipos[columna],
                        " o ".join(admitidos),
                    )
                )

    if errores:
        log("Esquema real: %s" % real)

        for error in errores:
            log("  contrato destino: %s" % error)

        raise RuntimeError(
            "La tabla destino no cumple el contrato"
        )


def leer_catalogo(spark):
    if not spark.catalog.tableExists(TABLA_ORIGEN):
        raise RuntimeError("No existe %s" % TABLA_ORIGEN)

    origen = spark.table(TABLA_ORIGEN)
    origen = origen.toDF(
        *[columna.lower() for columna in origen.columns]
    )

    tipos = dict(esquema(origen))

    if tipos.get("status") != "string":
        raise RuntimeError(
            "status falta o no es STRING en %s" % TABLA_ORIGEN
        )

    preparado = origen.select(
        F.trim(F.col("status")).alias("status_desc")
    )

    metricas = preparado.agg(
        F.count("*").alias("filas"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("status_desc").isNull()
                    | (F.col("status_desc") == ""),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("sin_status"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("status_desc")
                    == F.lit(DESCONOCIDO_TEXTO),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("colisiones_na"),
    ).collect()[0]

    log("Filas leídas de Silver          : %s" % metricas["filas"])
    log("Filas sin Status                : %s" % metricas["sin_status"])

    if metricas["colisiones_na"]:
        raise RuntimeError(
            "%s filas usan el valor reservado N/A"
            % metricas["colisiones_na"]
        )

    return (
        preparado.filter(
            F.col("status_desc").isNotNull()
            & (F.col("status_desc") != "")
        )
        .dropDuplicates(["status_desc"])
    )


def leer_destino(spark):
    validar_destino(spark)

    destino = spark.table(TABLA_DESTINO).select(
        "status_id",
        "status_desc",
        "load_process_id",
    )

    metricas = destino.agg(
        F.count("*").alias("filas"),
        F.countDistinct("status_id").alias("ids"),
        F.countDistinct("status_desc").alias("estados"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("status_id").isNull()
                    | F.col("status_desc").isNull()
                    | (F.trim(F.col("status_desc")) == "")
                    | F.col("load_process_id").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("invalidas"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("status_id")
                    == F.lit(DESCONOCIDO_ID),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("desconocidos"),
        F.coalesce(
            F.sum(
                F.when(
                    (
                        F.col("status_id")
                        != F.lit(DESCONOCIDO_ID)
                    )
                    & (F.col("status_id") <= F.lit(0)),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("ids_invalidos"),
    ).collect()[0]

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError("status_id duplicados")

    if metricas["estados"] != metricas["filas"]:
        raise RuntimeError("status_desc duplicados")

    if metricas["invalidas"]:
        raise RuntimeError(
            "La dimensión contiene valores nulos o vacíos"
        )

    if metricas["desconocidos"] > 1:
        raise RuntimeError(
            "Hay más de un miembro desconocido"
        )

    if metricas["ids_invalidos"]:
        raise RuntimeError(
            "Hay IDs no positivos distintos de -1"
        )

    return destino


def asegurar_desconocido(
    spark,
    destino,
    load_process_id,
):
    existe = (
        destino.filter(
            F.col("status_id") == F.lit(DESCONOCIDO_ID)
        )
        .limit(1)
        .count()
    )

    if existe:
        log("Miembro desconocido             : ya existe")
        return False

    schema = StructType(
        [
            StructField("status_id", IntegerType(), False),
            StructField("status_desc", StringType(), False),
            StructField("load_process_id", LongType(), False),
        ]
    )

    fila = spark.createDataFrame(
        [
            (
                DESCONOCIDO_ID,
                DESCONOCIDO_TEXTO,
                load_process_id,
            )
        ],
        schema=schema,
    )

    fila.writeTo(TABLA_DESTINO).append()
    spark.catalog.refreshTable(TABLA_DESTINO)

    log("Miembro desconocido             : insertado")
    return True


def preparar_nuevos(
    catalogo,
    destino,
    load_process_id,
):
    nuevos = catalogo.join(
        destino.select("status_desc"),
        on="status_desc",
        how="left_anti",
    )

    cantidad = nuevos.count()

    max_id = (
        destino.filter(F.col("status_id") > 0)
        .agg(
            F.coalesce(
                F.max("status_id"),
                F.lit(0),
            ).alias("max_id")
        )
        .collect()[0]["max_id"]
    )

    if max_id + cantidad > MAX_INT:
        raise RuntimeError(
            "La asignación de status_id excede INT"
        )

    nuevos = (
        nuevos.withColumn(
            "status_id",
            (
                F.row_number().over(
                    Window.orderBy("status_desc")
                )
                + F.lit(max_id)
            ).cast("int"),
        )
        .withColumn(
            "load_process_id",
            F.lit(load_process_id).cast("bigint"),
        )
        .select(
            "status_id",
            "status_desc",
            "load_process_id",
        )
    )

    return nuevos, cantidad


def validar_resultado(spark, catalogo):
    spark.catalog.refreshTable(TABLA_DESTINO)
    destino = leer_destino(spark)

    desconocidos = destino.filter(
        F.col("status_id") == F.lit(DESCONOCIDO_ID)
    ).count()

    if desconocidos != 1:
        raise RuntimeError(
            "Debe existir exactamente un miembro desconocido"
        )

    faltantes = catalogo.join(
        destino.select("status_desc"),
        on="status_desc",
        how="left_anti",
    ).count()

    if faltantes:
        raise RuntimeError(
            "%s estados no quedaron en la dimensión" % faltantes
        )

    log("Filas finales en dimensión      : %s" % destino.count())


def main():
    spark = None
    cacheados = []

    try:
        load_process_id = obtener_load_process_id()
        spark = crear_spark()

        log("=" * 68)
        log("OPTIMISTICA - GOLD - DIM STATUS")
        log("load_process_id: %s" % load_process_id)
        log("=" * 68)

        catalogo = leer_catalogo(spark).cache()
        cacheados.append(catalogo)

        log("Estados distintos               : %s" % catalogo.count())

        destino = leer_destino(spark).cache()
        cacheados.append(destino)

        if asegurar_desconocido(
            spark,
            destino,
            load_process_id,
        ):
            destino.unpersist()
            cacheados.remove(destino)

            spark.catalog.refreshTable(TABLA_DESTINO)
            destino = leer_destino(spark).cache()
            cacheados.append(destino)

        nuevos, cantidad = preparar_nuevos(
            catalogo,
            destino,
            load_process_id,
        )

        nuevos = nuevos.cache()
        cacheados.append(nuevos)

        log("Estados nuevos                  : %s" % cantidad)

        if cantidad:
            nuevos.writeTo(TABLA_DESTINO).append()
        else:
            log("Sin estados nuevos. No se escribe.")

        validar_resultado(spark, catalogo)

        log("=" * 68)
        log("CARGA DIM STATUS OK")
        log("=" * 68)
        return 0

    except Exception as exc:
        log("ERROR en carga DIM STATUS")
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
