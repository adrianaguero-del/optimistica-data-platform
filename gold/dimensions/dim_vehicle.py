#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# OPTIMISTICA - GOLD - DIM VEHICLE
#
# Fuente:
#   optimistica.colgdispatchs        (Silver, una fila por _id)
#
# Destino:
#   optimistica.ind_dim_vehicle_optimistica
#
# Grano:
#   una fila por TRIM(vehicle)
#
# Mapeo:
#   vehicle -> vehicle_cd
#
# Tipo:
#   Insert-only. No hay atributos mutables en el contrato, asi que un
#   vehiculo que ya existe no se reescribe y conserva su load_process_id.
#
# Filas sin vehiculo:
#   NO fallan. vehicle es un atributo opcional del despacho y no forma
#   parte del grano de la fact (code + productcode). Un despacho sin
#   vehiculo asignado es un dato legitimo: se excluye del catalogo, se
#   cuenta en el log, y la fact lo resuelve contra el miembro -1.
#
# Miembro desconocido:
#   vehicle_id = -1, vehicle_cd = 'N/A'.
#   Se inserta solo si no existe y no se reescribe nunca.
#
# Uso:
#   spark-submit dim_vehicle.py <load_process_id>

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
TABLA_DESTINO = "optimistica.ind_dim_vehicle_optimistica"

SCHEMA_DESTINO_ESPERADO: List[Tuple[str, str]] = [
    ("vehicle_id", "int"),
    ("vehicle_cd", "string"),
    ("load_process_id", "bigint"),
]

# Contrato de las columnas de Silver que usa el job.
CONTRATO_ORIGEN = {
    "_id": ("string",),
    "vehicle": ("string",),
}

DESCONOCIDO_ID = -1
DESCONOCIDO_VALOR = "N/A"

MAX_INT = 2_147_483_647


def log(mensaje: str) -> None:
    print(mensaje, flush=True)


def obtener_load_process_id() -> int:
    if len(sys.argv) != 2:
        raise RuntimeError(
            "Uso: spark-submit dim_vehicle.py "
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
        .appName("Optimistica_Gold_DIM_VEHICLE")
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

    # Convenciones comunes a todos los jobs del pipeline.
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
    """Nombre, tipo y posicion deben coincidir exactamente."""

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
    """Valida existencia y tipo de las columnas de Silver que usa el job."""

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
        F.trim(F.col("vehicle")).alias("vehicle_cd"),
    )


def construir_catalogo(df: DataFrame) -> DataFrame:
    """
    Devuelve el catalogo de vehiculos distintos.

    Las filas sin vehiculo no cortan el job: se informan y se excluyen.
    La fact las resuelve contra el miembro desconocido.
    """

    resumen = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.sum(
            F.when(
                F.col("vehicle_cd").isNull()
                | (F.col("vehicle_cd") == ""),
                1,
            ).otherwise(0)
        ).alias("sin_vehiculo"),
        F.sum(
            F.when(
                F.col("vehicle_cd") == F.lit(DESCONOCIDO_VALOR),
                1,
            ).otherwise(0)
        ).alias("colisiones"),
    ).collect()[0]

    log("Filas leidas de Silver         : %s" % resumen["filas"])

    if resumen["colisiones"]:
        raise RuntimeError(
            "%s filas de Silver traen vehicle = %r, que esta "
            "reservado para el miembro desconocido"
            % (resumen["colisiones"], DESCONOCIDO_VALOR)
        )

    if resumen["sin_vehiculo"]:
        log(
            "Filas sin vehiculo (excluidas) : %s"
            % resumen["sin_vehiculo"]
        )
        log(
            "  Son despachos sin vehiculo asignado. Se resuelven en la "
            "fact contra vehicle_id = %s." % DESCONOCIDO_ID
        )

        ejemplos = (
            df.filter(
                F.col("vehicle_cd").isNull()
                | (F.col("vehicle_cd") == "")
            )
            .select("_id")
            .limit(10)
            .collect()
        )

        for fila in ejemplos:
            log("  _id sin vehiculo: %s" % fila["_id"])

    # No se aplica UPPER: solo se normalizan espacios externos.
    return (
        df.filter(
            F.col("vehicle_cd").isNotNull()
            & (F.col("vehicle_cd") != "")
        )
        .select("vehicle_cd")
        .dropDuplicates(["vehicle_cd"])
    )


def leer_y_validar_destino(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_DESTINO):
        raise RuntimeError(
            "No existe la tabla destino %s" % TABLA_DESTINO
        )

    validar_contrato_destino(spark)

    df = spark.table(TABLA_DESTINO).select(
        "vehicle_id",
        "vehicle_cd",
        "load_process_id",
    )

    metricas = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.countDistinct("vehicle_id").alias("ids"),
        F.countDistinct("vehicle_cd").alias("vehiculos"),
        F.sum(
            F.when(
                F.col("vehicle_id").isNull()
                | F.col("vehicle_cd").isNull()
                | (F.trim(F.col("vehicle_cd")) == "")
                | F.col("load_process_id").isNull(),
                1,
            ).otherwise(0)
        ).alias("filas_invalidas"),
    ).collect()[0]

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError(
            "La dimension tiene vehicle_id duplicados"
        )

    if metricas["vehiculos"] != metricas["filas"]:
        raise RuntimeError(
            "La dimension tiene vehicle_cd duplicados"
        )

    if metricas["filas_invalidas"]:
        raise RuntimeError(
            "La dimension tiene claves, vehicle_cd o "
            "load_process_id nulos/vacios"
        )

    return df


def asegurar_miembro_desconocido(
    spark: SparkSession,
    df_destino: DataFrame,
    load_process_id: int,
) -> bool:
    """
    Inserta la fila -1 solo si no existe.

    No participa del MERGE: reescribirla en cada corrida cambiaria su
    load_process_id sin que la fila haya cambiado.
    """

    existe = (
        df_destino
        .filter(F.col("vehicle_id") == F.lit(DESCONOCIDO_ID))
        .limit(1)
        .count()
    )

    if existe:
        log("Miembro desconocido            : ya existe")
        return False

    esquema = StructType(
        [
            StructField("vehicle_id", IntegerType(), False),
            StructField("vehicle_cd", StringType(), False),
            StructField("load_process_id", LongType(), False),
        ]
    )

    fila = spark.createDataFrame(
        [
            (
                DESCONOCIDO_ID,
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


def preparar_nuevos(
    df_catalogo: DataFrame,
    df_destino: DataFrame,
    load_process_id: int,
) -> Tuple[DataFrame, int]:
    """Asigna IDs unicamente a los vehiculos que no existen todavia."""

    nuevos = (
        df_catalogo.alias("src")
        .join(
            df_destino.select("vehicle_cd").alias("dst"),
            on="vehicle_cd",
            how="left_anti",
        )
    )

    cantidad_nuevos = nuevos.count()

    # El maximo se toma solo sobre los IDs positivos: el miembro
    # desconocido vale -1 y arrastraria la secuencia a cero.
    max_id = (
        df_destino
        .filter(F.col("vehicle_id") > F.lit(0))
        .agg(
            F.coalesce(
                F.max("vehicle_id"),
                F.lit(0),
            ).alias("max_id")
        )
        .collect()[0]["max_id"]
    )

    if max_id + cantidad_nuevos > MAX_INT:
        raise RuntimeError(
            "La asignacion de vehicle_id excede el maximo de INT"
        )

    # Sin partitionBy la ventana usa un unico executor. Es aceptable
    # para una dimension chica y exige un unico escritor.
    ventana = Window.orderBy("vehicle_cd")

    nuevos_con_id = (
        nuevos
        .withColumn(
            "vehicle_id",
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
            "vehicle_id",
            "vehicle_cd",
            "load_process_id",
        )
    )

    return nuevos_con_id, cantidad_nuevos


def ejecutar_merge(
    spark: SparkSession,
    df_nuevos: DataFrame,
    cantidad_nuevos: int,
) -> None:
    if cantidad_nuevos == 0:
        log("No hay vehiculos nuevos. No se ejecuta MERGE.")
        return

    df_nuevos.createOrReplaceTempView(
        "tmp_ind_dim_vehicle_optimistica"
    )

    spark.sql(
        f"""
        MERGE INTO {TABLA_DESTINO} AS target
        USING tmp_ind_dim_vehicle_optimistica AS source
          ON target.vehicle_cd = source.vehicle_cd

        WHEN NOT MATCHED THEN
        INSERT (
            vehicle_id,
            vehicle_cd,
            load_process_id
        )
        VALUES (
            source.vehicle_id,
            source.vehicle_cd,
            source.load_process_id
        )
        """
    )


def validar_resultado(
    spark: SparkSession,
    df_catalogo: DataFrame,
) -> None:
    """Relee la tabla desde storage y valida el resultado final."""

    spark.catalog.refreshTable(TABLA_DESTINO)
    df_destino = spark.table(TABLA_DESTINO)

    metricas = df_destino.agg(
        F.count(F.lit(1)).alias("filas"),
        F.countDistinct("vehicle_id").alias("ids"),
        F.countDistinct("vehicle_cd").alias("vehiculos"),
        F.sum(
            F.when(
                F.col("vehicle_id").isNull()
                | F.col("vehicle_cd").isNull()
                | (F.trim(F.col("vehicle_cd")) == "")
                | F.col("load_process_id").isNull(),
                1,
            ).otherwise(0)
        ).alias("filas_invalidas"),
        F.sum(
            F.when(
                F.col("vehicle_id") == F.lit(DESCONOCIDO_ID),
                1,
            ).otherwise(0)
        ).alias("desconocidos"),
        F.sum(
            F.when(
                (F.col("vehicle_id") == F.lit(DESCONOCIDO_ID))
                & (F.col("vehicle_cd") != F.lit(DESCONOCIDO_VALOR)),
                1,
            ).otherwise(0)
        ).alias("desconocido_alterado"),
        F.sum(
            F.when(
                (F.col("vehicle_id") != F.lit(DESCONOCIDO_ID))
                & (F.col("vehicle_id") <= F.lit(0)),
                1,
            ).otherwise(0)
        ).alias("ids_fuera_de_rango"),
    ).collect()[0]

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError(
            "Resultado invalido: vehicle_id duplicados"
        )

    if metricas["vehiculos"] != metricas["filas"]:
        raise RuntimeError(
            "Resultado invalido: vehicle_cd duplicados"
        )

    if metricas["filas_invalidas"]:
        raise RuntimeError(
            "Resultado invalido: hay claves, vehicle_cd o "
            "load_process_id nulos/vacios"
        )

    if metricas["desconocidos"] != 1:
        raise RuntimeError(
            "Resultado invalido: se esperaba exactamente una fila "
            "con vehicle_id = %s y hay %s"
            % (DESCONOCIDO_ID, metricas["desconocidos"])
        )

    if metricas["desconocido_alterado"]:
        raise RuntimeError(
            "Resultado invalido: la fila %s no tiene vehicle_cd "
            "igual a %r" % (DESCONOCIDO_ID, DESCONOCIDO_VALOR)
        )

    if metricas["ids_fuera_de_rango"]:
        raise RuntimeError(
            "Resultado invalido: %s fila(s) con vehicle_id menor o "
            "igual a cero distinto de %s"
            % (metricas["ids_fuera_de_rango"], DESCONOCIDO_ID)
        )

    faltantes = (
        df_catalogo.alias("src")
        .join(
            df_destino.select("vehicle_cd").alias("dst"),
            on="vehicle_cd",
            how="left_anti",
        )
        .count()
    )

    if faltantes:
        raise RuntimeError(
            "%s vehiculos del origen no quedaron en la dimension"
            % faltantes
        )

    log("Filas finales en dimension     : %s" % metricas["filas"])


def main() -> int:
    spark = None
    cacheados = []

    try:
        load_process_id = obtener_load_process_id()
        spark = crear_sesion()

        log("=" * 68)
        log("OPTIMISTICA - GOLD - DIM VEHICLE")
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
            "Vehiculos distintos en Silver  : %s"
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

        df_nuevos, cantidad_nuevos = preparar_nuevos(
            df_catalogo,
            df_destino,
            load_process_id,
        )

        df_nuevos = df_nuevos.cache()
        cacheados.append(df_nuevos)
        df_nuevos.count()

        log("Vehiculos nuevos               : %s" % cantidad_nuevos)

        ejecutar_merge(spark, df_nuevos, cantidad_nuevos)

        validar_resultado(spark, df_catalogo)

        log("=" * 68)
        log("CARGA DIM VEHICLE OK")
        log("=" * 68)

        return 0

    except Exception as exc:
        log("ERROR en carga DIM VEHICLE")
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
