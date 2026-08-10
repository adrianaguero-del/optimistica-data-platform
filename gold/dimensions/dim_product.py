#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# OPTIMISTICA - GOLD - DIM PRODUCT (v2)
#
# Fuente:
#   optimistica.colgdispatchs        (Silver, una fila por _id)
#
# Destino:
#   optimistica.ind_dim_product_optimistica
#
# Grano:
#   una fila por TRIM(productcode)
#
# Mapeo:
#   productcode -> product_cd
#   product     -> product_desc
#
# Tipo:
#   SCD Tipo 1. Codigo nuevo -> INSERT. Descripcion modificada -> UPDATE.
#   Sin cambios -> no se escribe y load_process_id no se toca.
#
# Cambio v2 - regla de nulos (alineada con la convencion vigente):
#   La version anterior fallaba ante productcode nulo/vacio, justificado en
#   el grano descartado code + productcode. Regla vigente:
#     productcode nulo/vacio                 -> se excluye del catalogo;
#                                               la fact resolvera FK = -1
#     productcode informado, product ausente -> FAIL (dato parcial;
#                                               no se rellena con N/A)
#     productcode informado sin match        -> FAIL (regla de la fact)
#   Terminal queda como la unica dimension que falla ante clave nula
#   (provisional, a revalidar en TEST).
#
# Conflictos:
#   Si un product_cd trae mas de una descripcion, el job FALLA e imprime
#   ejemplos. No se elige una descripcion arbitrariamente.
#
# Miembro desconocido:
#   product_id = -1, product_cd = product_desc = 'N/A'.
#   Se inserta solo si no existe y no se reescribe nunca.
#
# Concurrencia:
#   MAX(product_id) + ROW_NUMBER() requiere un unico escritor.
#
# Uso:
#   spark-submit dim_product.py <load_process_id>

import sys
import traceback
from typing import List, Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


TABLA_ORIGEN = "optimistica.colgdispatchs"
TABLA_DESTINO = "optimistica.ind_dim_product_optimistica"

SCHEMA_DESTINO_ESPERADO: List[Tuple[str, str]] = [
    ("product_id", "int"),
    ("product_cd", "string"),
    ("product_desc", "string"),
    ("load_process_id", "bigint"),
]

# Las fechas se usan solo para mostrar conflictos. Se admiten ambos tipos
# porque CDE Spark 3.5 puede reportar timestamp_ntz y otros motores timestamp.
CONTRATO_ORIGEN = {
    "_id": ("string",),
    "productcode": ("string",),
    "product": ("string",),
    "createdat": ("timestamp", "timestamp_ntz"),
    "objectid_created_at": ("timestamp", "timestamp_ntz"),
}

DESCONOCIDO_ID = -1
DESCONOCIDO_VALOR = "N/A"
MAX_INT = 2_147_483_647


def log(mensaje: str) -> None:
    print(mensaje, flush=True)


def obtener_load_process_id() -> int:
    if len(sys.argv) != 2:
        raise RuntimeError(
            "Uso: spark-submit dim_product.py "
            "<load_process_id>"
        )

    try:
        valor = int(sys.argv[1])
    except ValueError as exc:
        raise RuntimeError(
            "load_process_id debe ser numerico: %r" % sys.argv[1]
        ) from exc

    if valor <= 0:
        raise RuntimeError(
            "load_process_id debe ser mayor que cero: %s" % valor
        )

    return valor


def crear_sesion() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("Optimistica_Gold_DIM_PRODUCT")
        .enableHiveSupport()
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.iceberg.spark.SparkSessionCatalog",
        )
        .config(
            "spark.sql.catalog.spark_catalog.type",
            "hive",
        )
        .getOrCreate()
    )

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    spark.sparkContext.setLogLevel("WARN")

    return spark


def esquema_de(df: DataFrame) -> List[Tuple[str, str]]:
    return [
        (
            campo.name.lower(),
            campo.dataType.simpleString().lower(),
        )
        for campo in df.schema.fields
    ]


def validar_contrato_origen(df: DataFrame) -> None:
    tipos_reales = dict(esquema_de(df))
    errores = []

    for columna, tipos_admitidos in CONTRATO_ORIGEN.items():
        if columna not in tipos_reales:
            errores.append("falta la columna %s" % columna)
            continue

        if tipos_reales[columna] not in tipos_admitidos:
            errores.append(
                "%s es %s y se esperaba %s"
                % (
                    columna,
                    tipos_reales[columna],
                    " o ".join(tipos_admitidos),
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

    if real == SCHEMA_DESTINO_ESPERADO:
        return

    log("Contrato real:")
    for posicion, campo in enumerate(real):
        log("  %s: %s" % (posicion, campo))

    log("Contrato esperado:")
    for posicion, campo in enumerate(SCHEMA_DESTINO_ESPERADO):
        log("  %s: %s" % (posicion, campo))

    raise RuntimeError(
        "La tabla destino no coincide con el contrato esperado"
    )


def leer_origen(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_ORIGEN):
        raise RuntimeError(
            "No existe la tabla origen %s" % TABLA_ORIGEN
        )

    df = spark.table(TABLA_ORIGEN)
    df = df.toDF(*[columna.lower() for columna in df.columns])

    validar_contrato_origen(df)

    return df.select(
        F.col("_id"),
        F.col("createdat"),
        F.col("objectid_created_at"),
        F.trim(F.col("productcode")).alias("product_cd"),
        F.trim(F.col("product")).alias("product_desc"),
    )


def validar_y_construir_catalogo(df: DataFrame) -> DataFrame:
    resumen = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("product_cd").isNull()
                    | (F.col("product_cd") == ""),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("sin_codigo"),
    ).collect()[0]

    log("Filas leidas de Silver          : %s" % resumen["filas"])
    log(
        "Filas sin productcode (excluidas del catalogo; la fact "
        "resolvera -1): %s" % resumen["sin_codigo"]
    )

    con_codigo = df.filter(
        F.col("product_cd").isNotNull()
        & (F.col("product_cd") != "")
    )

    resumen_codigo = con_codigo.agg(
        F.coalesce(
            F.sum(
                F.when(
                    F.col("product_desc").isNull()
                    | (F.col("product_desc") == ""),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("sin_descripcion"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("product_cd") == F.lit(DESCONOCIDO_VALOR),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("colisiones_na"),
    ).collect()[0]

    if resumen_codigo["sin_descripcion"]:
        raise RuntimeError(
            "%s filas con productcode informado y product ausente. "
            "Dato parcial: no se rellena con %r ni se descarta"
            % (resumen_codigo["sin_descripcion"], DESCONOCIDO_VALOR)
        )

    if resumen_codigo["colisiones_na"]:
        raise RuntimeError(
            "%s filas traen productcode = %r, valor reservado para el "
            "miembro desconocido"
            % (resumen_codigo["colisiones_na"], DESCONOCIDO_VALOR)
        )

    conflictos = (
        con_codigo.groupBy("product_cd")
        .agg(
            F.countDistinct("product_desc").alias(
                "descripciones_distintas"
            )
        )
        .filter(F.col("descripciones_distintas") > 1)
    )

    cantidad_conflictos = conflictos.count()

    if cantidad_conflictos:
        log(
            "Codigos con mas de una descripcion: %s"
            % cantidad_conflictos
        )

        detalle = (
            con_codigo.join(
                conflictos.select("product_cd"),
                on="product_cd",
                how="inner",
            )
            .select(
                "product_cd",
                "product_desc",
                "_id",
                "createdat",
                "objectid_created_at",
            )
            .orderBy(
                "product_cd",
                "product_desc",
                "createdat",
                "objectid_created_at",
                "_id",
            )
        )

        for fila in detalle.limit(50).collect():
            log("  conflicto: %s" % fila)

        raise RuntimeError(
            "La fuente tiene codigos de producto ambiguos"
        )

    return (
        con_codigo.select("product_cd", "product_desc")
        .dropDuplicates(["product_cd", "product_desc"])
    )


def leer_y_validar_destino(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_DESTINO):
        raise RuntimeError(
            "No existe la tabla destino %s" % TABLA_DESTINO
        )

    validar_contrato_destino(spark)

    df = spark.table(TABLA_DESTINO).select(
        "product_id",
        "product_cd",
        "product_desc",
        "load_process_id",
    )

    metricas = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.countDistinct("product_id").alias("ids"),
        F.countDistinct("product_cd").alias("codigos"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("product_id").isNull()
                    | F.col("product_cd").isNull()
                    | (F.trim(F.col("product_cd")) == "")
                    | F.col("product_desc").isNull()
                    | (F.trim(F.col("product_desc")) == "")
                    | F.col("load_process_id").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("filas_invalidas"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("product_id") == F.lit(DESCONOCIDO_ID),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("desconocidos"),
        F.coalesce(
            F.sum(
                F.when(
                    (F.col("product_id") == F.lit(DESCONOCIDO_ID))
                    & (
                        (F.col("product_cd") != F.lit(DESCONOCIDO_VALOR))
                        | (
                            F.col("product_desc")
                            != F.lit(DESCONOCIDO_VALOR)
                        )
                    ),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("desconocido_alterado"),
        F.coalesce(
            F.sum(
                F.when(
                    (F.col("product_cd") == F.lit(DESCONOCIDO_VALOR))
                    & (F.col("product_id") != F.lit(DESCONOCIDO_ID)),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("codigo_reservado_mal_usado"),
        F.coalesce(
            F.sum(
                F.when(
                    (F.col("product_id") != F.lit(DESCONOCIDO_ID))
                    & (F.col("product_id") <= F.lit(0)),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("ids_fuera_de_rango"),
    ).collect()[0]

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError("La dimension tiene product_id duplicados")

    if metricas["codigos"] != metricas["filas"]:
        raise RuntimeError("La dimension tiene product_cd duplicados")

    if metricas["filas_invalidas"]:
        raise RuntimeError(
            "La dimension tiene claves, descripcion o "
            "load_process_id nulos/vacios"
        )

    if metricas["desconocidos"] > 1:
        raise RuntimeError(
            "La dimension tiene mas de una fila con product_id = %s"
            % DESCONOCIDO_ID
        )

    if metricas["desconocido_alterado"]:
        raise RuntimeError(
            "La fila product_id = %s no contiene product_cd y "
            "product_desc iguales a %r"
            % (DESCONOCIDO_ID, DESCONOCIDO_VALOR)
        )

    if metricas["codigo_reservado_mal_usado"]:
        raise RuntimeError(
            "El codigo reservado %r esta asociado a un product_id "
            "distinto de %s"
            % (DESCONOCIDO_VALOR, DESCONOCIDO_ID)
        )

    if metricas["ids_fuera_de_rango"]:
        raise RuntimeError(
            "La dimension tiene IDs no positivos distintos de %s"
            % DESCONOCIDO_ID
        )

    return df


def asegurar_miembro_desconocido(
    spark: SparkSession,
    df_destino: DataFrame,
    load_process_id: int,
) -> bool:
    existe = (
        df_destino
        .filter(F.col("product_id") == F.lit(DESCONOCIDO_ID))
        .limit(1)
        .count()
    )

    if existe:
        log("Miembro desconocido             : ya existe")
        return False

    esquema = StructType(
        [
            StructField("product_id", IntegerType(), False),
            StructField("product_cd", StringType(), False),
            StructField("product_desc", StringType(), False),
            StructField("load_process_id", LongType(), False),
        ]
    )

    fila = spark.createDataFrame(
        [
            (
                DESCONOCIDO_ID,
                DESCONOCIDO_VALOR,
                DESCONOCIDO_VALOR,
                load_process_id,
            )
        ],
        schema=esquema,
    )

    fila.writeTo(TABLA_DESTINO).append()
    spark.catalog.refreshTable(TABLA_DESTINO)

    log("Miembro desconocido             : insertado")
    return True


def preparar_fuente_merge(
    df_catalogo: DataFrame,
    df_destino: DataFrame,
    load_process_id: int,
) -> Tuple[DataFrame, int, int]:
    destino_claves = df_destino.select(
        "product_id",
        "product_cd",
        "product_desc",
    )

    nuevos = (
        df_catalogo.alias("src")
        .join(
            destino_claves.select("product_cd").alias("dst"),
            on="product_cd",
            how="left_anti",
        )
    )

    cambiados = (
        df_catalogo.alias("src")
        .join(
            destino_claves.alias("dst"),
            on="product_cd",
            how="inner",
        )
        .filter(
            ~F.col("src.product_desc")
            .eqNullSafe(F.col("dst.product_desc"))
        )
        .select(
            F.col("dst.product_id").alias("product_id"),
            F.col("product_cd"),
            F.col("src.product_desc").alias("product_desc"),
            F.lit(load_process_id)
            .cast("bigint")
            .alias("load_process_id"),
        )
    )

    cantidad_nuevos = nuevos.count()
    cantidad_cambios = cambiados.count()

    max_id = (
        df_destino
        .filter(F.col("product_id") > F.lit(0))
        .agg(
            F.coalesce(
                F.max("product_id"),
                F.lit(0),
            ).alias("max_id")
        )
        .collect()[0]["max_id"]
    )

    if max_id + cantidad_nuevos > MAX_INT:
        raise RuntimeError(
            "La asignacion de product_id excede el maximo de INT"
        )

    ventana = Window.orderBy("product_cd")

    nuevos_con_id = (
        nuevos
        .withColumn(
            "product_id",
            (
                F.row_number().over(ventana)
                + F.lit(max_id)
            ).cast("int"),
        )
        .withColumn(
            "load_process_id",
            F.lit(load_process_id).cast("bigint"),
        )
        .select(
            "product_id",
            "product_cd",
            "product_desc",
            "load_process_id",
        )
    )

    fuente_merge = cambiados.unionByName(nuevos_con_id)
    return fuente_merge, cantidad_nuevos, cantidad_cambios


def ejecutar_merge(
    spark: SparkSession,
    df_merge: DataFrame,
    filas_merge: int,
) -> None:
    if filas_merge == 0:
        log(
            "Sin productos nuevos ni descripciones modificadas. "
            "No se ejecuta MERGE."
        )
        return

    df_merge.createOrReplaceTempView(
        "tmp_ind_dim_product_optimistica"
    )

    spark.sql(
        f"""
        MERGE INTO {TABLA_DESTINO} AS target
        USING tmp_ind_dim_product_optimistica AS source
          ON target.product_cd = source.product_cd

        WHEN MATCHED THEN
        UPDATE SET
            target.product_desc = source.product_desc,
            target.load_process_id = source.load_process_id

        WHEN NOT MATCHED THEN
        INSERT (
            product_id,
            product_cd,
            product_desc,
            load_process_id
        )
        VALUES (
            source.product_id,
            source.product_cd,
            source.product_desc,
            source.load_process_id
        )
        """
    )


def validar_resultado(
    spark: SparkSession,
    df_catalogo: DataFrame,
) -> None:
    spark.catalog.refreshTable(TABLA_DESTINO)
    df_destino = leer_y_validar_destino(spark)

    metricas = df_destino.agg(
        F.count(F.lit(1)).alias("filas"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("product_id") == F.lit(DESCONOCIDO_ID),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("desconocidos"),
    ).collect()[0]

    if metricas["desconocidos"] != 1:
        raise RuntimeError(
            "Resultado invalido: se esperaba exactamente una fila "
            "con product_id = %s y hay %s"
            % (DESCONOCIDO_ID, metricas["desconocidos"])
        )

    faltantes = (
        df_catalogo.alias("src")
        .join(
            df_destino.select("product_cd").alias("dst"),
            on="product_cd",
            how="left_anti",
        )
        .count()
    )

    if faltantes:
        raise RuntimeError(
            "%s productos del origen no quedaron en la dimension"
            % faltantes
        )

    diferencias = (
        df_catalogo.alias("src")
        .join(
            df_destino.select(
                "product_cd",
                "product_desc",
            ).alias("dst"),
            on="product_cd",
            how="inner",
        )
        .filter(
            ~F.col("src.product_desc")
            .eqNullSafe(F.col("dst.product_desc"))
        )
        .count()
    )

    if diferencias:
        raise RuntimeError(
            "%s productos quedaron con una descripcion distinta "
            "de Silver" % diferencias
        )

    log("Filas finales en dimension      : %s" % metricas["filas"])


def main() -> int:
    spark = None
    cacheados = []

    try:
        load_process_id = obtener_load_process_id()
        spark = crear_sesion()

        log("=" * 68)
        log("OPTIMISTICA - GOLD - DIM PRODUCT (v2)")
        log("version Spark  : %s" % spark.version)
        log("load_process_id: %s" % load_process_id)
        log(
            "timeZone       : %s"
            % spark.conf.get("spark.sql.session.timeZone")
        )
        log("origen         : %s" % TABLA_ORIGEN)
        log("destino        : %s" % TABLA_DESTINO)
        log("=" * 68)

        df_origen = leer_origen(spark).cache()
        cacheados.append(df_origen)

        if df_origen.count() == 0:
            raise RuntimeError("La tabla Silver no contiene registros")

        df_catalogo = validar_y_construir_catalogo(
            df_origen
        ).cache()
        cacheados.append(df_catalogo)

        log(
            "Productos distintos en Silver   : %s"
            % df_catalogo.count()
        )

        df_destino = leer_y_validar_destino(spark).cache()
        cacheados.append(df_destino)

        if asegurar_miembro_desconocido(
            spark,
            df_destino,
            load_process_id,
        ):
            df_destino.unpersist()
            cacheados.remove(df_destino)

            df_destino = leer_y_validar_destino(spark).cache()
            cacheados.append(df_destino)

        (
            df_merge,
            cantidad_nuevos,
            cantidad_cambios,
        ) = preparar_fuente_merge(
            df_catalogo,
            df_destino,
            load_process_id,
        )

        df_merge = df_merge.cache()
        cacheados.append(df_merge)
        filas_merge = df_merge.count()

        log("Productos nuevos                : %s" % cantidad_nuevos)
        log("Descripciones modificadas       : %s" % cantidad_cambios)
        log("Filas enviadas al MERGE         : %s" % filas_merge)

        ejecutar_merge(spark, df_merge, filas_merge)
        validar_resultado(spark, df_catalogo)

        log("=" * 68)
        log("CARGA DIM PRODUCT OK")
        log("=" * 68)
        return 0

    except Exception as exc:
        log("ERROR en carga DIM PRODUCT")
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
