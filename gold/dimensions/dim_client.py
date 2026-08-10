#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# OPTIMISTICA - GOLD - DIM CLIENT (v2)
#
# Fuente:
#   optimistica.colgdispatchs        (Silver, una fila por _id)
#
# Destino:
#   optimistica.ind_dim_client_optimistica
#
# Grano:
#   una fila por TRIM(client)
#
# Mapeo:
#   client       -> client_cd
#   customername -> client_desc
#
# Tipo:
#   SCD Tipo 1. Codigo nuevo -> INSERT. Descripcion modificada -> UPDATE.
#   Sin cambios -> no se escribe y load_process_id no se toca.
#
# Filas sin cliente:
#   NO fallan. client es una referencia opcional del despacho y no forma
#   parte del grano de la fact, que es una fila por Silver._id.
#   Se excluyen del catalogo, se cuentan en el log y la fact las resuelve
#   contra client_id = -1.
#
# Descripcion faltante:
#   Si client esta informado pero customername viene nulo/vacio, el job FALLA.
#
# Conflictos:
#   Si un client_cd trae mas de una descripcion, el job FALLA e imprime
#   ejemplos. No se elige una descripcion arbitrariamente.
#
# Miembro desconocido:
#   client_id = -1, client_cd = client_desc = 'N/A'.
#   Se inserta solo si no existe y no se reescribe nunca.
#
# Concurrencia:
#   MAX(client_id) + ROW_NUMBER() requiere un unico escritor.
#
# Uso:
#   spark-submit dim_client_v2_corregido.py <load_process_id>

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
TABLA_DESTINO = "optimistica.ind_dim_client_optimistica"

SCHEMA_DESTINO_ESPERADO: List[Tuple[str, str]] = [
    ("client_id", "int"),
    ("client_cd", "string"),
    ("client_desc", "string"),
    ("load_process_id", "bigint"),
]

CONTRATO_ORIGEN = {
    "_id": ("string",),
    "client": ("string",),
    "customername": ("string",),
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
            "Uso: spark-submit dim_client_v2_corregido.py "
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
        .appName("Optimistica_Gold_DIM_CLIENT")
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
        F.trim(F.col("client")).alias("client_cd"),
        F.trim(F.col("customername")).alias("client_desc"),
    )


def construir_catalogo(df: DataFrame) -> DataFrame:
    """
    Excluye clientes nulos/vacios y devuelve el catalogo valido.

    Si client esta informado, client_desc es obligatoria.
    """

    sin_cliente = (
        F.col("client_cd").isNull()
        | (F.col("client_cd") == "")
    )

    resumen = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.coalesce(
            F.sum(
                F.when(sin_cliente, 1).otherwise(0)
            ),
            F.lit(0),
        ).alias("sin_cliente"),
        F.coalesce(
            F.sum(
                F.when(
                    (~sin_cliente)
                    & (
                        F.col("client_desc").isNull()
                        | (F.col("client_desc") == "")
                    ),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("sin_descripcion"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("client_cd") == F.lit(DESCONOCIDO_VALOR),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("colisiones_na"),
    ).collect()[0]

    log("Filas leidas de Silver          : %s" % resumen["filas"])

    if resumen["colisiones_na"]:
        raise RuntimeError(
            "%s filas traen client = %r, valor reservado para el "
            "miembro desconocido"
            % (resumen["colisiones_na"], DESCONOCIDO_VALOR)
        )

    if resumen["sin_descripcion"]:
        detalle = (
            df.filter(
                (~sin_cliente)
                & (
                    F.col("client_desc").isNull()
                    | (F.col("client_desc") == "")
                )
            )
            .select(
                "_id",
                "client_cd",
                "createdat",
                "objectid_created_at",
            )
            .limit(20)
            .collect()
        )

        for fila in detalle:
            log("  cliente sin descripcion: %s" % (fila,))

        raise RuntimeError(
            "%s filas tienen client informado y customername "
            "nulo/vacio" % resumen["sin_descripcion"]
        )

    if resumen["sin_cliente"]:
        log(
            "Filas sin cliente (excluidas)  : %s"
            % resumen["sin_cliente"]
        )
        log(
            "  La fact debe resolverlas contra client_id = %s."
            % DESCONOCIDO_ID
        )

        ejemplos = (
            df.filter(sin_cliente)
            .select("_id", "client_desc")
            .limit(10)
            .collect()
        )

        for fila in ejemplos:
            log("  _id sin cliente: %s" % (fila,))

    df_validos = df.filter(~sin_cliente)

    conflictos = (
        df_validos.groupBy("client_cd")
        .agg(
            F.countDistinct("client_desc").alias(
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
            df_validos.join(
                conflictos.select("client_cd"),
                on="client_cd",
                how="inner",
            )
            .select(
                "client_cd",
                "client_desc",
                "_id",
                "createdat",
                "objectid_created_at",
            )
            .orderBy(
                "client_cd",
                "client_desc",
                "createdat",
                "objectid_created_at",
                "_id",
            )
        )

        for fila in detalle.limit(50).collect():
            log("  conflicto: %s" % (fila,))

        raise RuntimeError(
            "La fuente tiene codigos de cliente ambiguos"
        )

    return (
        df_validos.select("client_cd", "client_desc")
        .dropDuplicates(["client_cd"])
    )


def leer_y_validar_destino(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_DESTINO):
        raise RuntimeError(
            "No existe la tabla destino %s" % TABLA_DESTINO
        )

    validar_contrato_destino(spark)

    df = spark.table(TABLA_DESTINO).select(
        "client_id",
        "client_cd",
        "client_desc",
        "load_process_id",
    )

    metricas = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.countDistinct("client_id").alias("ids"),
        F.countDistinct("client_cd").alias("codigos"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("client_id").isNull()
                    | F.col("client_cd").isNull()
                    | (F.trim(F.col("client_cd")) == "")
                    | F.col("client_desc").isNull()
                    | (F.trim(F.col("client_desc")) == "")
                    | F.col("load_process_id").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("filas_invalidas"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("client_id") == F.lit(DESCONOCIDO_ID),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("desconocidos"),
        F.coalesce(
            F.sum(
                F.when(
                    (F.col("client_id") == F.lit(DESCONOCIDO_ID))
                    & (
                        (F.col("client_cd") != F.lit(DESCONOCIDO_VALOR))
                        | (
                            F.col("client_desc")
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
                    (
                        F.col("client_cd")
                        == F.lit(DESCONOCIDO_VALOR)
                    )
                    & (
                        F.col("client_id")
                        != F.lit(DESCONOCIDO_ID)
                    ),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("codigo_reservado_mal_usado"),
        F.coalesce(
            F.sum(
                F.when(
                    (F.col("client_id") != F.lit(DESCONOCIDO_ID))
                    & (F.col("client_id") <= F.lit(0)),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("ids_fuera_de_rango"),
    ).collect()[0]

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError(
            "La dimension tiene client_id duplicados"
        )

    if metricas["codigos"] != metricas["filas"]:
        raise RuntimeError(
            "La dimension tiene client_cd duplicados"
        )

    if metricas["filas_invalidas"]:
        raise RuntimeError(
            "La dimension tiene claves, descripcion o "
            "load_process_id nulos/vacios"
        )

    if metricas["desconocidos"] > 1:
        raise RuntimeError(
            "La dimension tiene mas de una fila con client_id = %s"
            % DESCONOCIDO_ID
        )

    if metricas["desconocido_alterado"]:
        raise RuntimeError(
            "La fila client_id = %s no contiene client_cd y "
            "client_desc iguales a %r"
            % (DESCONOCIDO_ID, DESCONOCIDO_VALOR)
        )

    if metricas["codigo_reservado_mal_usado"]:
        raise RuntimeError(
            "El codigo reservado %r esta asociado a un client_id "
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
        .filter(F.col("client_id") == F.lit(DESCONOCIDO_ID))
        .limit(1)
        .count()
    )

    if existe:
        log("Miembro desconocido             : ya existe")
        return False

    esquema = StructType(
        [
            StructField("client_id", IntegerType(), False),
            StructField("client_cd", StringType(), False),
            StructField("client_desc", StringType(), False),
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
        "client_id",
        "client_cd",
        "client_desc",
    )

    nuevos = (
        df_catalogo.alias("src")
        .join(
            destino_claves.select("client_cd").alias("dst"),
            on="client_cd",
            how="left_anti",
        )
    )

    cambiados = (
        df_catalogo.alias("src")
        .join(
            destino_claves.alias("dst"),
            on="client_cd",
            how="inner",
        )
        .filter(
            ~F.col("src.client_desc")
            .eqNullSafe(F.col("dst.client_desc"))
        )
        .select(
            F.col("dst.client_id").alias("client_id"),
            F.col("client_cd"),
            F.col("src.client_desc").alias("client_desc"),
            F.lit(load_process_id)
            .cast("bigint")
            .alias("load_process_id"),
        )
    )

    cantidad_nuevos = nuevos.count()
    cantidad_cambios = cambiados.count()

    max_id = (
        df_destino
        .filter(F.col("client_id") > F.lit(0))
        .agg(
            F.coalesce(
                F.max("client_id"),
                F.lit(0),
            ).alias("max_id")
        )
        .collect()[0]["max_id"]
    )

    if max_id + cantidad_nuevos > MAX_INT:
        raise RuntimeError(
            "La asignacion de client_id excede el maximo de INT"
        )

    ventana = Window.orderBy("client_cd")

    nuevos_con_id = (
        nuevos
        .withColumn(
            "client_id",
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
            "client_id",
            "client_cd",
            "client_desc",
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
            "Sin clientes nuevos ni descripciones modificadas. "
            "No se ejecuta MERGE."
        )
        return

    df_merge.createOrReplaceTempView(
        "tmp_ind_dim_client_optimistica"
    )

    spark.sql(
        f"""
        MERGE INTO {TABLA_DESTINO} AS target
        USING tmp_ind_dim_client_optimistica AS source
          ON target.client_cd = source.client_cd

        WHEN MATCHED THEN
        UPDATE SET
            target.client_desc =
                source.client_desc,
            target.load_process_id =
                source.load_process_id

        WHEN NOT MATCHED THEN
        INSERT (
            client_id,
            client_cd,
            client_desc,
            load_process_id
        )
        VALUES (
            source.client_id,
            source.client_cd,
            source.client_desc,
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
                    F.col("client_id") == F.lit(DESCONOCIDO_ID),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("desconocidos"),
    ).collect()[0]

    if metricas["desconocidos"] != 1:
        raise RuntimeError(
            "Resultado invalido: se esperaba exactamente una fila "
            "con client_id = %s y hay %s"
            % (DESCONOCIDO_ID, metricas["desconocidos"])
        )

    faltantes = (
        df_catalogo.alias("src")
        .join(
            df_destino.select("client_cd").alias("dst"),
            on="client_cd",
            how="left_anti",
        )
        .count()
    )

    if faltantes:
        raise RuntimeError(
            "%s clientes del origen no quedaron en la dimension"
            % faltantes
        )

    diferencias = (
        df_catalogo.alias("src")
        .join(
            df_destino.select(
                "client_cd",
                "client_desc",
            ).alias("dst"),
            on="client_cd",
            how="inner",
        )
        .filter(
            ~F.col("src.client_desc")
            .eqNullSafe(F.col("dst.client_desc"))
        )
        .count()
    )

    if diferencias:
        raise RuntimeError(
            "%s clientes quedaron con una descripcion distinta "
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
        log("OPTIMISTICA - GOLD - DIM CLIENT (v2)")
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
            raise RuntimeError(
                "La tabla Silver no contiene registros"
            )

        df_catalogo = construir_catalogo(df_origen).cache()
        cacheados.append(df_catalogo)

        log(
            "Clientes distintos en Silver    : %s"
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

        log("Clientes nuevos                 : %s" % cantidad_nuevos)
        log("Descripciones modificadas       : %s" % cantidad_cambios)
        log("Filas enviadas al MERGE         : %s" % filas_merge)

        ejecutar_merge(
            spark,
            df_merge,
            filas_merge,
        )

        validar_resultado(
            spark,
            df_catalogo,
        )

        log("=" * 68)
        log("CARGA DIM CLIENT OK")
        log("=" * 68)

        return 0

    except Exception as exc:
        log("ERROR en carga DIM CLIENT")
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
