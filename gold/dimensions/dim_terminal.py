#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# OPTIMISTICA - GOLD - DIM TERMINAL (v2)
#
# Fuente:
#   optimistica.colgdispatchs        (Silver, una fila por _id)
#
# Destino:
#   optimistica.ind_dim_terminal_optimistica
#
# Grano:
#   una fila por TRIM(center)
#
# Mapeo:
#   center   -> terminal_cd
#   terminal -> terminal_desc
#
# Tipo:
#   SCD Tipo 1.
#   Codigo nuevo -> INSERT.
#   Descripcion modificada -> UPDATE.
#   Sin cambios -> no se escribe y load_process_id no se toca.
#
# Reglas de calidad:
#   - center nulo/vacio:
#       se excluye de la dimension; la fact resolvera terminal_id = -1.
#   - center informado y terminal nulo/vacio:
#       FAIL.
#   - center = 'N/A':
#       FAIL por colision con el miembro desconocido.
#   - mismo center con mas de una descripcion:
#       FAIL; no se elige un ganador arbitrariamente.
#
# Miembro desconocido:
#   terminal_id = -1
#   terminal_cd = 'N/A'
#   terminal_desc = 'N/A'
#
# Uso:
#   spark-submit dim_terminal.py <load_process_id>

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
TABLA_DESTINO = "optimistica.ind_dim_terminal_optimistica"

SCHEMA_DESTINO_ESPERADO: List[Tuple[str, str]] = [
    ("terminal_id", "int"),
    ("terminal_cd", "string"),
    ("terminal_desc", "string"),
    ("load_process_id", "bigint"),
]

CONTRATO_ORIGEN = {
    "_id": ("string",),
    "center": ("string",),
    "terminal": ("string",),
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
            "Uso: spark-submit dim_terminal.py "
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
        .appName("Optimistica_Gold_DIM_TERMINAL")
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


def validar_contrato_destino(spark: SparkSession) -> None:
    if not spark.catalog.tableExists(TABLA_DESTINO):
        raise RuntimeError(
            "No existe la tabla destino %s" % TABLA_DESTINO
        )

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


def validar_contrato_origen(df: DataFrame) -> None:
    tipos = dict(esquema_de(df))
    errores = []

    for columna, admitidos in CONTRATO_ORIGEN.items():
        if columna not in tipos:
            errores.append("falta la columna %s" % columna)
            continue

        if tipos[columna] not in admitidos:
            errores.append(
                "%s es %s y se esperaba %s"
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
        F.trim(F.col("center")).alias("terminal_cd"),
        F.trim(F.col("terminal")).alias("terminal_desc"),
        F.col("createdat"),
        F.col("objectid_created_at"),
    )


def filtrar_center_informado(df: DataFrame) -> Tuple[DataFrame, int, int]:
    metricas = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("terminal_cd").isNull()
                    | (F.col("terminal_cd") == ""),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("sin_center"),
    ).collect()[0]

    filas = int(metricas["filas"])
    sin_center = int(metricas["sin_center"])

    validos = df.filter(
        F.col("terminal_cd").isNotNull()
        & (F.col("terminal_cd") != "")
    )

    return validos, filas, sin_center


def validar_origen(df: DataFrame) -> None:
    """
    El DataFrame recibido ya contiene solamente filas con center informado.

    Se valida:
      1. descripcion informada;
      2. ausencia de colision con el literal reservado N/A;
      3. ausencia de codigos con descripciones contradictorias.
    """

    resumen = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("terminal_cd").isNull()
                    | (F.col("terminal_cd") == ""),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("sin_codigo"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("terminal_desc").isNull()
                    | (F.col("terminal_desc") == ""),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("sin_descripcion"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("terminal_cd") == F.lit(DESCONOCIDO_VALOR),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("colisiones"),
    ).collect()[0]

    log("Filas validas para Terminal     : %s" % resumen["filas"])

    if resumen["sin_codigo"]:
        raise RuntimeError(
            "Error interno: quedaron %s filas sin terminal_cd "
            "despues del filtro"
            % resumen["sin_codigo"]
        )

    if resumen["sin_descripcion"]:
        raise RuntimeError(
            "%s filas con center informado no tienen "
            "terminal_desc valida"
            % resumen["sin_descripcion"]
        )

    if resumen["colisiones"]:
        raise RuntimeError(
            "%s filas de Silver traen terminal_cd = %r, que esta "
            "reservado para el miembro desconocido"
            % (resumen["colisiones"], DESCONOCIDO_VALOR)
        )

    ambiguos = (
        df.groupBy("terminal_cd")
        .agg(
            F.countDistinct("terminal_desc")
            .alias("descripciones_distintas")
        )
        .filter(F.col("descripciones_distintas") > 1)
    )

    codigos_ambiguos = [
        fila["terminal_cd"]
        for fila in ambiguos.select("terminal_cd").collect()
    ]

    if not codigos_ambiguos:
        return

    log("")
    log("=" * 68)
    log("CONFLICTO: codigos de terminal con mas de una descripcion")
    log("=" * 68)
    log(
        "No se elige una version automaticamente. Ningun campo "
        "disponible sirve hoy como desempate: batch_id y createdat "
        "empatan, y objectid_created_at fecha la reimportacion, no "
        "la modificacion del dato."
    )
    log("")

    detalle = (
        df.filter(F.col("terminal_cd").isin(codigos_ambiguos))
        .orderBy("terminal_cd", "terminal_desc", "objectid_created_at")
    )

    for fila in detalle.limit(200).collect():
        log(
            "  %s | %s | createdat=%s | objectid_created_at=%s | _id=%s"
            % (
                fila["terminal_cd"],
                fila["terminal_desc"],
                fila["createdat"],
                fila["objectid_created_at"],
                fila["_id"],
            )
        )

    log("=" * 68)

    raise RuntimeError(
        "%s codigo(s) de terminal con descripciones contradictorias"
        % len(codigos_ambiguos)
    )


def catalogo_origen(df: DataFrame) -> DataFrame:
    return df.select(
        "terminal_cd",
        "terminal_desc",
    ).dropDuplicates(["terminal_cd"])


def leer_y_validar_destino(spark: SparkSession) -> DataFrame:
    validar_contrato_destino(spark)

    df = spark.table(TABLA_DESTINO).select(
        "terminal_id",
        "terminal_cd",
        "terminal_desc",
        "load_process_id",
    )

    metricas = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.countDistinct("terminal_id").alias("ids"),
        F.countDistinct("terminal_cd").alias("codigos"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("terminal_id").isNull()
                    | F.col("terminal_cd").isNull()
                    | (F.trim(F.col("terminal_cd")) == "")
                    | F.col("terminal_desc").isNull()
                    | (F.trim(F.col("terminal_desc")) == "")
                    | F.col("load_process_id").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("filas_invalidas"),
    ).collect()[0]

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError(
            "La dimension tiene terminal_id duplicados"
        )

    if metricas["codigos"] != metricas["filas"]:
        raise RuntimeError(
            "La dimension tiene terminal_cd duplicados"
        )

    if metricas["filas_invalidas"]:
        raise RuntimeError(
            "La dimension tiene claves, descripcion o "
            "load_process_id nulos/vacios"
        )

    return df


def asegurar_miembro_desconocido(
    spark: SparkSession,
    df_destino: DataFrame,
    load_process_id: int,
) -> bool:
    existe = (
        df_destino
        .filter(F.col("terminal_id") == F.lit(DESCONOCIDO_ID))
        .limit(1)
        .count()
    )

    if existe:
        log("Miembro desconocido            : ya existe")
        return False

    esquema = StructType(
        [
            StructField("terminal_id", IntegerType(), False),
            StructField("terminal_cd", StringType(), False),
            StructField("terminal_desc", StringType(), False),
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

    log("Miembro desconocido            : insertado")
    return True


def preparar_fuente_merge(
    df_origen: DataFrame,
    df_destino: DataFrame,
    load_process_id: int,
) -> Tuple[DataFrame, int, int]:
    destino_claves = df_destino.select(
        "terminal_id",
        "terminal_cd",
        "terminal_desc",
    )

    nuevos = (
        df_origen.alias("src")
        .join(
            destino_claves.select("terminal_cd").alias("dst"),
            on="terminal_cd",
            how="left_anti",
        )
    )

    cambiados = (
        df_origen.alias("src")
        .join(
            destino_claves.alias("dst"),
            on="terminal_cd",
            how="inner",
        )
        .filter(
            ~F.col("src.terminal_desc")
            .eqNullSafe(F.col("dst.terminal_desc"))
        )
        .select(
            F.col("dst.terminal_id").alias("terminal_id"),
            F.col("terminal_cd"),
            F.col("src.terminal_desc").alias("terminal_desc"),
            F.lit(load_process_id)
            .cast("bigint")
            .alias("load_process_id"),
        )
    )

    cantidad_nuevos = nuevos.count()
    cantidad_cambios = cambiados.count()

    max_id = (
        df_destino
        .filter(F.col("terminal_id") > F.lit(0))
        .agg(
            F.coalesce(
                F.max("terminal_id"),
                F.lit(0),
            ).alias("max_id")
        )
        .collect()[0]["max_id"]
    )

    if max_id + cantidad_nuevos > MAX_INT:
        raise RuntimeError(
            "La asignacion de terminal_id excede el maximo de INT"
        )

    ventana = Window.orderBy("terminal_cd")

    nuevos_con_id = (
        nuevos
        .withColumn(
            "terminal_id",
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
            "terminal_id",
            "terminal_cd",
            "terminal_desc",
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
            "Sin terminales nuevas ni descripciones modificadas. "
            "No se ejecuta MERGE."
        )
        return

    df_merge.createOrReplaceTempView(
        "tmp_ind_dim_terminal_optimistica"
    )

    spark.sql(
        f"""
        MERGE INTO {TABLA_DESTINO} AS target
        USING tmp_ind_dim_terminal_optimistica AS source
          ON target.terminal_cd = source.terminal_cd

        WHEN MATCHED THEN
        UPDATE SET
            target.terminal_desc =
                source.terminal_desc,
            target.load_process_id =
                source.load_process_id

        WHEN NOT MATCHED THEN
        INSERT (
            terminal_id,
            terminal_cd,
            terminal_desc,
            load_process_id
        )
        VALUES (
            source.terminal_id,
            source.terminal_cd,
            source.terminal_desc,
            source.load_process_id
        )
        """
    )


def validar_resultado(
    spark: SparkSession,
    df_origen: DataFrame,
) -> None:
    spark.catalog.refreshTable(TABLA_DESTINO)
    df_destino = spark.table(TABLA_DESTINO)

    metricas = df_destino.agg(
        F.count(F.lit(1)).alias("filas"),
        F.countDistinct("terminal_id").alias("ids"),
        F.countDistinct("terminal_cd").alias("codigos"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("terminal_id").isNull()
                    | F.col("terminal_cd").isNull()
                    | (F.trim(F.col("terminal_cd")) == "")
                    | F.col("terminal_desc").isNull()
                    | (F.trim(F.col("terminal_desc")) == "")
                    | F.col("load_process_id").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("filas_invalidas"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("terminal_id") == F.lit(DESCONOCIDO_ID),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("desconocidos"),
        F.coalesce(
            F.sum(
                F.when(
                    (F.col("terminal_id") == F.lit(DESCONOCIDO_ID))
                    & (
                        (F.col("terminal_cd") != F.lit(DESCONOCIDO_VALOR))
                        | (
                            F.col("terminal_desc")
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
                    (F.col("terminal_id") != F.lit(DESCONOCIDO_ID))
                    & (F.col("terminal_id") <= F.lit(0)),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("ids_fuera_de_rango"),
    ).collect()[0]

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError(
            "Resultado invalido: terminal_id duplicados"
        )

    if metricas["codigos"] != metricas["filas"]:
        raise RuntimeError(
            "Resultado invalido: terminal_cd duplicados"
        )

    if metricas["filas_invalidas"]:
        raise RuntimeError(
            "Resultado invalido: hay claves, descripcion o "
            "load_process_id nulos/vacios"
        )

    if metricas["desconocidos"] != 1:
        raise RuntimeError(
            "Resultado invalido: se esperaba exactamente una fila "
            "con terminal_id = %s y hay %s"
            % (DESCONOCIDO_ID, metricas["desconocidos"])
        )

    if metricas["desconocido_alterado"]:
        raise RuntimeError(
            "Resultado invalido: la fila %s no tiene terminal_cd y "
            "terminal_desc iguales a %r"
            % (DESCONOCIDO_ID, DESCONOCIDO_VALOR)
        )

    if metricas["ids_fuera_de_rango"]:
        raise RuntimeError(
            "Resultado invalido: %s fila(s) con terminal_id menor o "
            "igual a cero distinto de %s"
            % (metricas["ids_fuera_de_rango"], DESCONOCIDO_ID)
        )

    faltantes = (
        df_origen.alias("src")
        .join(
            df_destino.select("terminal_cd").alias("dst"),
            on="terminal_cd",
            how="left_anti",
        )
        .count()
    )

    if faltantes:
        raise RuntimeError(
            "%s terminales del origen no quedaron en la dimension"
            % faltantes
        )

    diferencias = (
        df_origen.alias("src")
        .join(
            df_destino.alias("dst"),
            on="terminal_cd",
            how="inner",
        )
        .filter(
            ~F.col("src.terminal_desc")
            .eqNullSafe(F.col("dst.terminal_desc"))
        )
        .count()
    )

    if diferencias:
        raise RuntimeError(
            "%s terminales quedaron con una descripcion distinta "
            "de Silver" % diferencias
        )

    log("Filas finales en dimension     : %s" % metricas["filas"])


def main() -> int:
    spark = None
    cacheados = []

    try:
        load_process_id = obtener_load_process_id()
        spark = crear_sesion()

        log("=" * 68)
        log("OPTIMISTICA - GOLD - DIM TERMINAL (v2)")
        log("version Spark  : %s" % spark.version)
        log("load_process_id: %s" % load_process_id)
        log(
            "timeZone       : %s"
            % spark.conf.get("spark.sql.session.timeZone")
        )
        log("origen         : %s" % TABLA_ORIGEN)
        log("destino        : %s" % TABLA_DESTINO)
        log("=" * 68)

        df_origen_crudo = leer_origen(spark).cache()
        cacheados.append(df_origen_crudo)

        (
            df_origen_valido,
            filas_silver,
            filas_sin_center,
        ) = filtrar_center_informado(df_origen_crudo)

        log("Filas leidas de Silver         : %s" % filas_silver)
        log("Filas sin center excluidas     : %s" % filas_sin_center)

        df_origen = df_origen_valido.cache()
        cacheados.append(df_origen)

        if df_origen.count() == 0:
            raise RuntimeError(
                "Silver no contiene terminales con center informado"
            )

        validar_origen(df_origen)

        df_catalogo = catalogo_origen(df_origen).cache()
        cacheados.append(df_catalogo)

        log(
            "Terminales distintas en Silver : %s"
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

            spark.catalog.refreshTable(TABLA_DESTINO)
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

        log("Terminales nuevas              : %s" % cantidad_nuevos)
        log("Descripciones modificadas      : %s" % cantidad_cambios)
        log("Filas enviadas al MERGE        : %s" % filas_merge)

        ejecutar_merge(spark, df_merge, filas_merge)
        validar_resultado(spark, df_catalogo)

        log("=" * 68)
        log("CARGA DIM TERMINAL OK")
        log("=" * 68)

        return 0

    except Exception as exc:
        log("ERROR en carga DIM TERMINAL")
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
