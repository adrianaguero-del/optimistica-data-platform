#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# OPTIMISTICA - GOLD - DIM SCOPE
#
# Fuente:
#   optimistica.colgappoptimizationqueue
#
# Destino:
#   optimistica.ind_dim_scope_optimistica
#
# Grano:
#   una fila por TRIM(scope)
#
# Tipo:
#   Insert-only.
#
# Reglas:
#   - scope nulo o vacío: se excluye; la fact usa scope_id = -1;
#   - scope = 'N/A': FAIL por colisión con el miembro desconocido;
#   - nuevos scopes: INSERT;
#   - existentes: no se reescriben;
#   - miembro desconocido: -1 / N/A.
#
# Uso:
#   spark-submit dim_scope.py <load_process_id>

import sys
import traceback
from typing import Dict, List, Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


TABLA_ORIGEN = "optimistica.colgappoptimizationqueue"
TABLA_DESTINO = "optimistica.ind_dim_scope_optimistica"

CONTRATO_ORIGEN: Dict[str, Tuple[str, ...]] = {
    "scope": ("string",),
}

CONTRATO_DESTINO = [
    ("scope_id", ("int",)),
    ("scope_desc", ("string",)),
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
            "Uso: spark-submit dim_scope.py "
            "<load_process_id>"
        )

    try:
        valor = int(sys.argv[1])
    except ValueError as exc:
        raise RuntimeError(
            "load_process_id debe ser numérico: %r" % sys.argv[1]
        ) from exc

    if valor <= 0:
        raise RuntimeError(
            "load_process_id debe ser mayor que cero"
        )

    return valor


def crear_sesion() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("Optimistica_Gold_DIM_SCOPE")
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
            errores.append("falta %s" % columna)
        elif tipos[columna] not in admitidos:
            errores.append(
                "%s es %s; se esperaba %s"
                % (
                    columna,
                    tipos[columna],
                    " o ".join(admitidos),
                )
            )

    if errores:
        for error in errores:
            log("  contrato origen: %s" % error)

        raise RuntimeError(
            "%s no cumple el contrato esperado" % TABLA_ORIGEN
        )


def validar_contrato_destino(spark: SparkSession) -> None:
    real = esquema_de(spark.table(TABLA_DESTINO))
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
        log("Contrato esperado: %s" % CONTRATO_DESTINO)

        for error in errores:
            log("  contrato destino: %s" % error)

        raise RuntimeError(
            "La tabla destino no cumple el contrato"
        )


def leer_origen(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_ORIGEN):
        raise RuntimeError("No existe %s" % TABLA_ORIGEN)

    df = normalizar_columnas(spark.table(TABLA_ORIGEN))
    validar_contrato_origen(df)

    preparado = df.select(
        F.trim(F.col("scope")).alias("scope_desc")
    )

    metricas = preparado.agg(
        F.count("*").alias("filas"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scope_desc").isNull()
                    | (F.col("scope_desc") == ""),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("sin_scope"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scope_desc")
                    == F.lit(DESCONOCIDO_TEXTO),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("colisiones_na"),
    ).collect()[0]

    log("Filas leídas de Silver          : %s" % metricas["filas"])
    log("Filas sin Scope                 : %s" % metricas["sin_scope"])

    if metricas["colisiones_na"]:
        raise RuntimeError(
            "%s filas usan el valor reservado %r"
            % (
                metricas["colisiones_na"],
                DESCONOCIDO_TEXTO,
            )
        )

    return (
        preparado.filter(
            F.col("scope_desc").isNotNull()
            & (F.col("scope_desc") != "")
        )
        .dropDuplicates(["scope_desc"])
    )


def leer_y_validar_destino(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_DESTINO):
        raise RuntimeError("No existe %s" % TABLA_DESTINO)

    validar_contrato_destino(spark)

    df = spark.table(TABLA_DESTINO).select(
        "scope_id",
        "scope_desc",
        "load_process_id",
    )

    metricas = df.agg(
        F.count("*").alias("filas"),
        F.countDistinct("scope_id").alias("ids"),
        F.countDistinct("scope_desc").alias("scopes"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scope_id").isNull()
                    | F.col("scope_desc").isNull()
                    | (F.trim(F.col("scope_desc")) == "")
                    | F.col("load_process_id").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("invalidas"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scope_id") == F.lit(DESCONOCIDO_ID),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("desconocidos"),
        F.coalesce(
            F.sum(
                F.when(
                    (
                        F.col("scope_id")
                        != F.lit(DESCONOCIDO_ID)
                    )
                    & (F.col("scope_id") <= F.lit(0)),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("ids_invalidos"),
    ).collect()[0]

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError("scope_id duplicados")

    if metricas["scopes"] != metricas["filas"]:
        raise RuntimeError("scope_desc duplicados")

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

    return df


def asegurar_desconocido(
    spark: SparkSession,
    destino: DataFrame,
    load_process_id: int,
) -> bool:
    existe = (
        destino.filter(
            F.col("scope_id") == F.lit(DESCONOCIDO_ID)
        )
        .limit(1)
        .count()
    )

    if existe:
        log("Miembro desconocido             : ya existe")
        return False

    schema = StructType(
        [
            StructField("scope_id", IntegerType(), False),
            StructField("scope_desc", StringType(), False),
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
    catalogo: DataFrame,
    destino: DataFrame,
    load_process_id: int,
):
    nuevos = catalogo.join(
        destino.select("scope_desc"),
        on="scope_desc",
        how="left_anti",
    )

    cantidad_nuevos = nuevos.count()

    max_id = (
        destino.filter(F.col("scope_id") > 0)
        .agg(
            F.coalesce(
                F.max("scope_id"),
                F.lit(0),
            ).alias("max_id")
        )
        .collect()[0]["max_id"]
    )

    if max_id + cantidad_nuevos > MAX_INT:
        raise RuntimeError(
            "La asignación de scope_id excede INT"
        )

    nuevos_con_id = (
        nuevos.withColumn(
            "scope_id",
            (
                F.row_number().over(
                    Window.orderBy("scope_desc")
                )
                + F.lit(max_id)
            ).cast("int"),
        )
        .withColumn(
            "load_process_id",
            F.lit(load_process_id).cast("bigint"),
        )
        .select(
            "scope_id",
            "scope_desc",
            "load_process_id",
        )
    )

    return nuevos_con_id, cantidad_nuevos


def insertar_nuevos(
    nuevos: DataFrame,
    cantidad: int,
) -> None:
    if cantidad == 0:
        log("Sin scopes nuevos. No se escribe.")
        return

    nuevos.writeTo(TABLA_DESTINO).append()


def validar_resultado(
    spark: SparkSession,
    catalogo: DataFrame,
) -> None:
    spark.catalog.refreshTable(TABLA_DESTINO)
    destino = leer_y_validar_destino(spark)

    desconocidos = destino.filter(
        F.col("scope_id") == F.lit(DESCONOCIDO_ID)
    ).count()

    if desconocidos != 1:
        raise RuntimeError(
            "Debe existir exactamente un miembro desconocido"
        )

    faltantes = catalogo.join(
        destino.select("scope_desc"),
        on="scope_desc",
        how="left_anti",
    ).count()

    if faltantes:
        raise RuntimeError(
            "%s scopes no quedaron en la dimensión" % faltantes
        )

    log("Filas finales en dimensión      : %s" % destino.count())


def main() -> int:
    spark = None
    cacheados = []

    try:
        load_process_id = obtener_load_process_id()
        spark = crear_sesion()

        log("=" * 68)
        log("OPTIMISTICA - GOLD - DIM SCOPE")
        log("load_process_id: %s" % load_process_id)
        log("=" * 68)

        catalogo = leer_origen(spark).cache()
        cacheados.append(catalogo)

        log("Scopes distintos                : %s" % catalogo.count())

        destino = leer_y_validar_destino(spark).cache()
        cacheados.append(destino)

        if asegurar_desconocido(
            spark,
            destino,
            load_process_id,
        ):
            destino.unpersist()
            cacheados.remove(destino)

            spark.catalog.refreshTable(TABLA_DESTINO)
            destino = leer_y_validar_destino(spark).cache()
            cacheados.append(destino)

        nuevos, cantidad = preparar_nuevos(
            catalogo,
            destino,
            load_process_id,
        )

        nuevos = nuevos.cache()
        cacheados.append(nuevos)

        log("Scopes nuevos                   : %s" % cantidad)

        insertar_nuevos(nuevos, cantidad)
        validar_resultado(spark, catalogo)

        log("=" * 68)
        log("CARGA DIM SCOPE OK")
        log("=" * 68)
        return 0

    except Exception as exc:
        log("ERROR en carga DIM SCOPE")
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
