#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# OPTIMISTICA - GOLD - DIM BUSINESS UNIT
#
# Fuente:  optimistica.colgdispatchs
# Destino: optimistica.ind_dim_businessunit_optimistica
#
# Estado funcional:
#   PROVISIONAL. En DEV, businessunit y areadescription vienen nulos en
#   las 35 filas. El contrato debe revalidarse en TEST.
#
# Grano provisional:
#   una fila por TRIM(businessunit)
#
# Reglas:
#   - ambos atributos ausentes: excluir del catalogo; la fact usa ID -1;
#   - solo uno informado: FAIL;
#   - valor nuevo: INSERT;
#   - area modificada: UPDATE SCD Tipo 1;
#   - sin cambios: no escribir;
#   - miembro desconocido: -1 / N/A / N/A.
#
# Uso:
#   spark-submit dim_businessunit_v2_corregido.py <load_process_id>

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
TABLA_DESTINO = "optimistica.ind_dim_businessunit_optimistica"

SCHEMA_DESTINO_ESPERADO: List[Tuple[str, str]] = [
    ("businessunit_id", "int"),
    ("businessunit_desc", "string"),
    ("areadescription_desc", "string"),
    ("load_process_id", "bigint"),
]

CONTRATO_ORIGEN = {
    "_id": ("string",),
    "businessunit": ("string",),
    "areadescription": ("string",),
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
            "Uso: spark-submit dim_businessunit_v2_corregido.py "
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
        .appName("Optimistica_Gold_DIM_BUSINESSUNIT")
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


def validar_contrato_origen(df: DataFrame) -> None:
    tipos = dict(esquema_de(df))
    errores = []

    for columna, admitidos in CONTRATO_ORIGEN.items():
        if columna not in tipos:
            errores.append("falta la columna %s" % columna)
        elif tipos[columna] not in admitidos:
            errores.append(
                "%s es %s y se esperaba %s"
                % (columna, tipos[columna], " o ".join(admitidos))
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
        raise RuntimeError("No existe la tabla origen %s" % TABLA_ORIGEN)

    df = spark.table(TABLA_ORIGEN)
    df = df.toDF(*[columna.lower() for columna in df.columns])

    validar_contrato_origen(df)

    return df.select(
        F.col("_id"),
        F.trim(F.col("businessunit")).alias("businessunit_desc"),
        F.trim(F.col("areadescription")).alias("areadescription_desc"),
        F.col("createdat"),
        F.col("objectid_created_at"),
    )


def construir_catalogo(df: DataFrame) -> DataFrame:
    sin_bu = (
        F.col("businessunit_desc").isNull()
        | (F.col("businessunit_desc") == "")
    )
    sin_area = (
        F.col("areadescription_desc").isNull()
        | (F.col("areadescription_desc") == "")
    )

    resumen = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.coalesce(
            F.sum(F.when(sin_bu & sin_area, 1).otherwise(0)),
            F.lit(0),
        ).alias("ambos_ausentes"),
        F.coalesce(
            F.sum(F.when((~sin_bu) & sin_area, 1).otherwise(0)),
            F.lit(0),
        ).alias("sin_area"),
        F.coalesce(
            F.sum(F.when(sin_bu & (~sin_area), 1).otherwise(0)),
            F.lit(0),
        ).alias("sin_businessunit"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("businessunit_desc")
                    == F.lit(DESCONOCIDO_VALOR),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("colision_bu"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("areadescription_desc")
                    == F.lit(DESCONOCIDO_VALOR),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("colision_area"),
    ).collect()[0]

    log("Filas leidas de Silver          : %s" % resumen["filas"])

    if resumen["colision_bu"] or resumen["colision_area"]:
        raise RuntimeError(
            "La fuente usa %r, valor reservado para el miembro "
            "desconocido" % DESCONOCIDO_VALOR
        )

    if resumen["sin_area"] or resumen["sin_businessunit"]:
        detalle = (
            df.filter(
                ((~sin_bu) & sin_area)
                | (sin_bu & (~sin_area))
            )
            .select(
                "_id",
                "businessunit_desc",
                "areadescription_desc",
                "createdat",
                "objectid_created_at",
            )
            .limit(50)
            .collect()
        )

        for fila in detalle:
            log("  fila incompleta: %s" % (fila,))

        raise RuntimeError(
            "Business Unit parcialmente informada: %s fila(s) sin "
            "area y %s fila(s) sin businessunit"
            % (resumen["sin_area"], resumen["sin_businessunit"])
        )

    if resumen["ambos_ausentes"]:
        log(
            "Filas sin Business Unit        : %s"
            % resumen["ambos_ausentes"]
        )
        log(
            "  Se excluyen del catalogo. La fact debe resolverlas "
            "contra businessunit_id = %s." % DESCONOCIDO_ID
        )

        for fila in (
            df.filter(sin_bu & sin_area)
            .select("_id")
            .limit(10)
            .collect()
        ):
            log("  _id sin Business Unit: %s" % fila["_id"])

    validos = df.filter((~sin_bu) & (~sin_area))

    conflictos = (
        validos.groupBy("businessunit_desc")
        .agg(
            F.countDistinct("areadescription_desc").alias(
                "areas_distintas"
            )
        )
        .filter(F.col("areas_distintas") > 1)
    )

    cantidad_conflictos = conflictos.count()

    if cantidad_conflictos:
        detalle = (
            validos.join(
                conflictos.select("businessunit_desc"),
                on="businessunit_desc",
                how="inner",
            )
            .select(
                "businessunit_desc",
                "areadescription_desc",
                "_id",
                "createdat",
                "objectid_created_at",
            )
            .orderBy(
                "businessunit_desc",
                "areadescription_desc",
                "createdat",
                "objectid_created_at",
                "_id",
            )
        )

        for fila in detalle.limit(50).collect():
            log("  conflicto: %s" % (fila,))

        raise RuntimeError(
            "%s Business Unit(s) asociadas a varias areas"
            % cantidad_conflictos
        )

    return (
        validos.select(
            "businessunit_desc",
            "areadescription_desc",
        )
        .dropDuplicates(["businessunit_desc"])
    )


def leer_y_validar_destino(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_DESTINO):
        raise RuntimeError(
            "No existe la tabla destino %s" % TABLA_DESTINO
        )

    validar_contrato_destino(spark)

    df = spark.table(TABLA_DESTINO).select(
        "businessunit_id",
        "businessunit_desc",
        "areadescription_desc",
        "load_process_id",
    )

    metricas = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.countDistinct("businessunit_id").alias("ids"),
        F.countDistinct("businessunit_desc").alias("businessunits"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("businessunit_id").isNull()
                    | F.col("businessunit_desc").isNull()
                    | (F.trim(F.col("businessunit_desc")) == "")
                    | F.col("areadescription_desc").isNull()
                    | (F.trim(F.col("areadescription_desc")) == "")
                    | F.col("load_process_id").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("invalidas"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("businessunit_id") == F.lit(DESCONOCIDO_ID),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("desconocidos"),
        F.coalesce(
            F.sum(
                F.when(
                    (F.col("businessunit_id") == F.lit(DESCONOCIDO_ID))
                    & (
                        (
                            F.col("businessunit_desc")
                            != F.lit(DESCONOCIDO_VALOR)
                        )
                        | (
                            F.col("areadescription_desc")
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
                        F.col("businessunit_desc")
                        == F.lit(DESCONOCIDO_VALOR)
                    )
                    & (
                        F.col("businessunit_id")
                        != F.lit(DESCONOCIDO_ID)
                    ),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("reservado_mal_usado"),
        F.coalesce(
            F.sum(
                F.when(
                    (
                        F.col("businessunit_id")
                        != F.lit(DESCONOCIDO_ID)
                    )
                    & (F.col("businessunit_id") <= F.lit(0)),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("ids_fuera_de_rango"),
    ).collect()[0]

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError("businessunit_id duplicados")

    if metricas["businessunits"] != metricas["filas"]:
        raise RuntimeError("businessunit_desc duplicados")

    if metricas["invalidas"]:
        raise RuntimeError(
            "La dimension contiene valores nulos o vacios"
        )

    if metricas["desconocidos"] > 1:
        raise RuntimeError(
            "Hay mas de una fila con businessunit_id = -1"
        )

    if metricas["desconocido_alterado"]:
        raise RuntimeError(
            "La fila -1 no contiene N/A en ambos atributos"
        )

    if metricas["reservado_mal_usado"]:
        raise RuntimeError(
            "N/A esta asociado a un ID distinto de -1"
        )

    if metricas["ids_fuera_de_rango"]:
        raise RuntimeError(
            "Hay IDs no positivos distintos de -1"
        )

    return df


def asegurar_miembro_desconocido(
    spark: SparkSession,
    df_destino: DataFrame,
    load_process_id: int,
) -> bool:
    existe = (
        df_destino
        .filter(
            F.col("businessunit_id") == F.lit(DESCONOCIDO_ID)
        )
        .limit(1)
        .count()
    )

    if existe:
        log("Miembro desconocido             : ya existe")
        return False

    esquema = StructType(
        [
            StructField("businessunit_id", IntegerType(), False),
            StructField("businessunit_desc", StringType(), False),
            StructField(
                "areadescription_desc",
                StringType(),
                False,
            ),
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
    catalogo: DataFrame,
    destino: DataFrame,
    load_process_id: int,
) -> Tuple[DataFrame, int, int]:
    claves = destino.select(
        "businessunit_id",
        "businessunit_desc",
        "areadescription_desc",
    )

    nuevos = catalogo.join(
        claves.select("businessunit_desc"),
        on="businessunit_desc",
        how="left_anti",
    )

    cambiados = (
        catalogo.alias("src")
        .join(
            claves.alias("dst"),
            on="businessunit_desc",
            how="inner",
        )
        .filter(
            ~F.col("src.areadescription_desc")
            .eqNullSafe(F.col("dst.areadescription_desc"))
        )
        .select(
            F.col("dst.businessunit_id").alias(
                "businessunit_id"
            ),
            F.col("businessunit_desc"),
            F.col("src.areadescription_desc").alias(
                "areadescription_desc"
            ),
            F.lit(load_process_id)
            .cast("bigint")
            .alias("load_process_id"),
        )
    )

    cantidad_nuevos = nuevos.count()
    cantidad_cambios = cambiados.count()

    max_id = (
        destino
        .filter(F.col("businessunit_id") > F.lit(0))
        .agg(
            F.coalesce(
                F.max("businessunit_id"),
                F.lit(0),
            ).alias("max_id")
        )
        .collect()[0]["max_id"]
    )

    if max_id + cantidad_nuevos > MAX_INT:
        raise RuntimeError(
            "La asignacion de IDs excede el maximo de INT"
        )

    nuevos_con_id = (
        nuevos
        .withColumn(
            "businessunit_id",
            (
                F.row_number().over(
                    Window.orderBy("businessunit_desc")
                )
                + F.lit(max_id)
            ).cast("int"),
        )
        .withColumn(
            "load_process_id",
            F.lit(load_process_id).cast("bigint"),
        )
        .select(
            "businessunit_id",
            "businessunit_desc",
            "areadescription_desc",
            "load_process_id",
        )
    )

    return (
        cambiados.unionByName(nuevos_con_id),
        cantidad_nuevos,
        cantidad_cambios,
    )


def ejecutar_merge(
    spark: SparkSession,
    fuente: DataFrame,
    filas_merge: int,
) -> None:
    if filas_merge == 0:
        log(
            "Sin Business Units nuevas ni areas modificadas. "
            "No se ejecuta MERGE."
        )
        return

    fuente.createOrReplaceTempView(
        "tmp_ind_dim_businessunit_optimistica"
    )

    spark.sql(
        f"""
        MERGE INTO {TABLA_DESTINO} AS target
        USING tmp_ind_dim_businessunit_optimistica AS source
          ON target.businessunit_desc =
             source.businessunit_desc

        WHEN MATCHED THEN UPDATE SET
            target.areadescription_desc =
                source.areadescription_desc,
            target.load_process_id =
                source.load_process_id

        WHEN NOT MATCHED THEN INSERT (
            businessunit_id,
            businessunit_desc,
            areadescription_desc,
            load_process_id
        ) VALUES (
            source.businessunit_id,
            source.businessunit_desc,
            source.areadescription_desc,
            source.load_process_id
        )
        """
    )


def validar_resultado(
    spark: SparkSession,
    catalogo: DataFrame,
) -> None:
    spark.catalog.refreshTable(TABLA_DESTINO)
    destino = leer_y_validar_destino(spark)

    desconocidos = destino.filter(
        F.col("businessunit_id") == F.lit(DESCONOCIDO_ID)
    ).count()

    if desconocidos != 1:
        raise RuntimeError(
            "Se esperaba exactamente una fila -1 y hay %s"
            % desconocidos
        )

    faltantes = (
        catalogo.join(
            destino.select("businessunit_desc"),
            on="businessunit_desc",
            how="left_anti",
        )
        .count()
    )

    if faltantes:
        raise RuntimeError(
            "%s Business Units no quedaron en la dimension"
            % faltantes
        )

    diferencias = (
        catalogo.alias("src")
        .join(
            destino.select(
                "businessunit_desc",
                "areadescription_desc",
            ).alias("dst"),
            on="businessunit_desc",
            how="inner",
        )
        .filter(
            ~F.col("src.areadescription_desc")
            .eqNullSafe(F.col("dst.areadescription_desc"))
        )
        .count()
    )

    if diferencias:
        raise RuntimeError(
            "%s Business Units quedaron con un area distinta"
            % diferencias
        )

    log(
        "Filas finales en dimension      : %s"
        % destino.count()
    )


def main() -> int:
    spark = None
    cacheados = []

    try:
        load_process_id = obtener_load_process_id()
        spark = crear_sesion()

        log("=" * 68)
        log("OPTIMISTICA - GOLD - DIM BUSINESS UNIT")
        log("version Spark  : %s" % spark.version)
        log("load_process_id: %s" % load_process_id)
        log("origen         : %s" % TABLA_ORIGEN)
        log("destino        : %s" % TABLA_DESTINO)
        log("=" * 68)

        origen = leer_origen(spark).cache()
        cacheados.append(origen)

        if origen.count() == 0:
            raise RuntimeError(
                "La tabla Silver no contiene registros"
            )

        catalogo = construir_catalogo(origen).cache()
        cacheados.append(catalogo)

        log(
            "Business Units distintas        : %s"
            % catalogo.count()
        )

        destino = leer_y_validar_destino(spark).cache()
        cacheados.append(destino)

        if asegurar_miembro_desconocido(
            spark,
            destino,
            load_process_id,
        ):
            destino.unpersist()
            cacheados.remove(destino)

            spark.catalog.refreshTable(TABLA_DESTINO)
            destino = leer_y_validar_destino(spark).cache()
            cacheados.append(destino)

        fuente, nuevos, cambios = preparar_fuente_merge(
            catalogo,
            destino,
            load_process_id,
        )

        fuente = fuente.cache()
        cacheados.append(fuente)
        filas_merge = fuente.count()

        log("Business Units nuevas           : %s" % nuevos)
        log("Areas modificadas                : %s" % cambios)
        log("Filas enviadas al MERGE         : %s" % filas_merge)

        ejecutar_merge(spark, fuente, filas_merge)
        validar_resultado(spark, catalogo)

        log("=" * 68)
        log("CARGA DIM BUSINESS UNIT OK")
        log("=" * 68)

        return 0

    except Exception as exc:
        log("ERROR en carga DIM BUSINESS UNIT")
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
