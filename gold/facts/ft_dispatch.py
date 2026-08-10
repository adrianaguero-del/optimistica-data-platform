#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# =====================================================================================
# OPTIMISTICA - GOLD - FACT DISPATCH (v2 FINAL)
#
# Fuente:
#   optimistica.colgdispatchs
#
# Destino:
#   optimistica.ind_ft_dispatch_optimistica
#
# Grano:
#   una fila por Silver._id.
#
# PK lógica:
#   dispatch_id = Silver._id.
#
# Mapeos relevantes:
#   terminal_id       <- center = dim_terminal.terminal_cd
#   vehicle_id        <- vehicle = dim_vehicle.vehicle_cd
#   product_id        <- productcode = dim_product.product_cd
#   client_id         <- client = dim_client.client_cd
#   businessunit_id   <- businessunit = dim_businessunit.businessunit_desc
#   scenario_id       <- scenarioid = dim_scenario.scenario_cd
#   dispatchnumber_cd <- code
#
# Escritura:
#   reconstrucción completa mediante overwrite(F.lit(True)).
#
# Reglas de FK:
#   - clave natural nula/vacía: miembro desconocido -1;
#   - clave natural informada y no encontrada: FAIL;
#   - ninguna FK puede quedar NULL.
#
# Uso:
#   spark-submit ft_dispatch_v2_validado.py <load_process_id>
# =====================================================================================

import sys
import traceback
from typing import Dict, List, Sequence, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


ORIGEN = "optimistica.colgdispatchs"
DESTINO = "optimistica.ind_ft_dispatch_optimistica"

DESCONOCIDO_ID = -1
DESCONOCIDO_TEXTO = "N/A"

DIMENSIONES: Dict[str, Dict[str, str]] = {
    "terminal": {
        "tabla": "optimistica.ind_dim_terminal_optimistica",
        "id": "terminal_id",
        "nk": "terminal_cd",
        "source_nk": "_terminal_nk",
        "tipo_nk": "string",
    },
    "vehicle": {
        "tabla": "optimistica.ind_dim_vehicle_optimistica",
        "id": "vehicle_id",
        "nk": "vehicle_cd",
        "source_nk": "_vehicle_nk",
        "tipo_nk": "string",
    },
    "product": {
        "tabla": "optimistica.ind_dim_product_optimistica",
        "id": "product_id",
        "nk": "product_cd",
        "source_nk": "_product_nk",
        "tipo_nk": "string",
    },
    "client": {
        "tabla": "optimistica.ind_dim_client_optimistica",
        "id": "client_id",
        "nk": "client_cd",
        "source_nk": "_client_nk",
        "tipo_nk": "string",
    },
    "businessunit": {
        "tabla": "optimistica.ind_dim_businessunit_optimistica",
        "id": "businessunit_id",
        "nk": "businessunit_desc",
        "source_nk": "_businessunit_nk",
        "tipo_nk": "string",
    },
    "scenario": {
        "tabla": "optimistica.ind_dim_scenario_optimistica",
        "id": "scenario_id",
        "nk": "scenario_cd",
        "source_nk": "_scenario_nk",
        "tipo_nk": "int",
    },
}

COLUMNAS_ORIGEN = (
    "_id",
    "center",
    "vehicle",
    "productcode",
    "client",
    "businessunit",
    "scenarioid",
    "travelnumber",
    "code",
    "departuredate",
    "arrivaldate",
    "volume",
    "quantityamount",
    "deleted",
    "confirmed",
)

CONTRATO_DESTINO: Sequence[Tuple[str, Tuple[str, ...]]] = (
    ("dispatch_id", ("string",)),
    ("terminal_id", ("int",)),
    ("vehicle_id", ("int",)),
    ("product_id", ("int",)),
    ("client_id", ("int",)),
    ("businessunit_id", ("int",)),
    ("scenario_id", ("int",)),
    ("travelnumber_cd", ("string",)),
    ("dispatchnumber_cd", ("string",)),
    ("departure_dttm", ("timestamp", "timestamp_ntz")),
    ("arrival_dttm", ("timestamp", "timestamp_ntz")),
    ("volume_qty", ("decimal(18,6)",)),
    ("quantityamount_qty", ("decimal(18,6)",)),
    ("deleted_ind", ("boolean",)),
    ("confirmed_ind", ("boolean",)),
    ("load_process_id", ("bigint",)),
)


def log(mensaje: str) -> None:
    print(mensaje, flush=True)


def crear_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("Optimistica_Gold_FT_DISPATCH")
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
    spark.conf.set(
        "spark.sql.legacy.timeParserPolicy",
        "CORRECTED",
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def obtener_load_process_id() -> int:
    if len(sys.argv) != 2:
        raise RuntimeError(
            "Uso: spark-submit ft_dispatch_v2_validado.py "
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


def normalizar_columnas(df: DataFrame) -> DataFrame:
    nombres = [columna.lower() for columna in df.columns]

    if len(nombres) != len(set(nombres)):
        raise RuntimeError(
            "Hay columnas duplicadas al normalizar a minúsculas"
        )

    return df.toDF(*nombres)


def esquema(df: DataFrame) -> List[Tuple[str, str]]:
    return [
        (
            campo.name.lower(),
            campo.dataType.simpleString().lower(),
        )
        for campo in df.schema.fields
    ]


def validar_existe(
    spark: SparkSession,
    tabla: str,
) -> None:
    if not spark.catalog.tableExists(tabla):
        raise RuntimeError("No existe tabla %s" % tabla)


def texto_normalizado(nombre: str):
    valor = F.trim(F.col(nombre).cast("string"))

    return F.when(
        valor.isNull() | (valor == ""),
        F.lit(None).cast("string"),
    ).otherwise(valor)


def validar_contrato_destino(
    spark: SparkSession,
) -> None:
    validar_existe(spark, DESTINO)

    real = esquema(
        normalizar_columnas(spark.table(DESTINO))
    )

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
        log("Esquema real destino: %s" % real)

        for error in errores:
            log("  contrato: %s" % error)

        raise RuntimeError(
            "%s no cumple el contrato esperado" % DESTINO
        )


def preparar_origen(
    spark: SparkSession,
) -> DataFrame:
    validar_existe(spark, ORIGEN)

    df = normalizar_columnas(spark.table(ORIGEN))

    faltantes = [
        columna
        for columna in COLUMNAS_ORIGEN
        if columna not in df.columns
    ]

    if faltantes:
        raise RuntimeError(
            "%s no contiene: %s"
            % (ORIGEN, ", ".join(faltantes))
        )

    preparado = df.select(
        texto_normalizado("_id").alias("dispatch_id"),
        texto_normalizado("center").alias("_terminal_nk"),
        texto_normalizado("vehicle").alias("_vehicle_nk"),
        texto_normalizado("productcode").alias("_product_nk"),
        texto_normalizado("client").alias("_client_nk"),
        texto_normalizado("businessunit").alias(
            "_businessunit_nk"
        ),
        F.col("scenarioid").cast("int").alias("_scenario_nk"),
        texto_normalizado("travelnumber").alias(
            "travelnumber_cd"
        ),
        texto_normalizado("code").alias(
            "dispatchnumber_cd"
        ),
        F.col("departuredate").cast("timestamp").alias(
            "departure_dttm"
        ),
        F.col("arrivaldate").cast("timestamp").alias(
            "arrival_dttm"
        ),
        F.col("volume").cast("decimal(18,6)").alias(
            "volume_qty"
        ),
        F.col("quantityamount").cast("decimal(18,6)").alias(
            "quantityamount_qty"
        ),
        F.col("deleted").cast("boolean").alias(
            "deleted_ind"
        ),
        F.col("confirmed").cast("boolean").alias(
            "confirmed_ind"
        ),
    )

    metricas = preparado.agg(
        F.count("*").alias("filas"),
        F.countDistinct("dispatch_id").alias("ids"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("dispatch_id").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("ids_nulos"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("travelnumber_cd").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("travelnumber_nulos"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("dispatchnumber_cd").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("dispatchnumber_nulos"),
    ).collect()[0]

    log("Filas Silver                    : %s" % metricas["filas"])
    log("dispatch_id distintos           : %s" % metricas["ids"])
    log(
        "travelnumber_cd nulos          : %s"
        % metricas["travelnumber_nulos"]
    )
    log(
        "dispatchnumber_cd nulos        : %s"
        % metricas["dispatchnumber_nulos"]
    )

    if metricas["filas"] == 0:
        raise RuntimeError(
            "Silver vacía: no se sobrescribe Gold"
        )

    if metricas["ids_nulos"]:
        raise RuntimeError(
            "Existen _id nulos o vacíos"
        )

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError(
            "Silver contiene _id duplicados"
        )

    claves_texto = [
        "_terminal_nk",
        "_vehicle_nk",
        "_product_nk",
        "_client_nk",
        "_businessunit_nk",
    ]

    condicion_colision = None

    for columna in claves_texto:
        actual = (
            F.col(columna)
            == F.lit(DESCONOCIDO_TEXTO)
        )
        condicion_colision = (
            actual
            if condicion_colision is None
            else condicion_colision | actual
        )

    if preparado.filter(
        condicion_colision
    ).limit(1).count():
        raise RuntimeError(
            "Silver usa N/A como clave natural real"
        )

    # scenario_cd = -1 está reservado para el miembro desconocido.
    # Un scenarioid nulo se resolverá a scenario_id = -1; en cambio,
    # un valor informado igual a -1 se considera una colisión de datos.
    if preparado.filter(
        F.col("_scenario_nk") == F.lit(DESCONOCIDO_ID)
    ).limit(1).count():
        raise RuntimeError(
            "Silver usa -1 como scenarioid real; valor reservado "
            "para el miembro desconocido"
        )

    return preparado


def leer_dimension(
    spark: SparkSession,
    nombre: str,
) -> DataFrame:
    spec = DIMENSIONES[nombre]
    tabla = spec["tabla"]
    columna_id = spec["id"]
    columna_nk = spec["nk"]
    tipo_nk = spec["tipo_nk"]

    validar_existe(spark, tabla)

    df = normalizar_columnas(spark.table(tabla))

    for columna in (columna_id, columna_nk):
        if columna not in df.columns:
            raise RuntimeError(
                "%s no contiene %s"
                % (tabla, columna)
            )

    if tipo_nk == "string":
        nk = texto_normalizado(columna_nk)
    else:
        nk = F.col(columna_nk).cast(tipo_nk)

    lookup = df.select(
        F.col(columna_id).cast("int").alias(
            "_%s_id" % nombre
        ),
        nk.alias("_%s_nk_dim" % nombre),
    )

    metricas = lookup.agg(
        F.count("*").alias("filas"),
        F.countDistinct(
            "_%s_id" % nombre
        ).alias("ids"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("_%s_id" % nombre)
                    == F.lit(DESCONOCIDO_ID),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("desconocidos"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("_%s_id" % nombre).isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("ids_nulos"),
    ).collect()[0]

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError(
            "%s contiene IDs duplicados" % tabla
        )

    if metricas["desconocidos"] != 1:
        raise RuntimeError(
            "%s debe contener exactamente un ID -1"
            % tabla
        )

    if metricas["ids_nulos"]:
        raise RuntimeError(
            "%s contiene IDs nulos" % tabla
        )

    reales = lookup.filter(
        F.col("_%s_id" % nombre)
        != F.lit(DESCONOCIDO_ID)
    )

    problema_natural = (
        reales.groupBy("_%s_nk_dim" % nombre)
        .count()
        .filter(
            F.col("_%s_nk_dim" % nombre).isNull()
            | (F.col("count") > 1)
        )
        .limit(1)
        .count()
    )

    if problema_natural:
        raise RuntimeError(
            "%s contiene claves naturales nulas "
            "o duplicadas" % tabla
        )

    return lookup


def resolver_dimensiones(
    origen: DataFrame,
    lookups: Dict[str, DataFrame],
    load_process_id: int,
) -> DataFrame:
    unido = origen

    for nombre, spec in DIMENSIONES.items():
        unido = unido.join(
            lookups[nombre],
            unido[spec["source_nk"]]
            == lookups[nombre][
                "_%s_nk_dim" % nombre
            ],
            "left",
        )

    conflictos_expr = []

    for nombre, spec in DIMENSIONES.items():
        conflictos_expr.append(
            F.coalesce(
                F.sum(
                    F.when(
                        F.col(
                            spec["source_nk"]
                        ).isNotNull()
                        & F.col(
                            "_%s_id" % nombre
                        ).isNull(),
                        1,
                    ).otherwise(0)
                ),
                F.lit(0),
            ).alias(nombre)
        )

    conflictos = (
        unido.agg(*conflictos_expr)
        .collect()[0]
        .asDict()
    )

    conflictos = {
        nombre: cantidad
        for nombre, cantidad in conflictos.items()
        if cantidad
    }

    if conflictos:
        raise RuntimeError(
            "Claves informadas sin dimensión: %s"
            % conflictos
        )

    return unido.select(
        "dispatch_id",
        F.coalesce(
            F.col("_terminal_id"),
            F.lit(DESCONOCIDO_ID),
        ).cast("int").alias("terminal_id"),
        F.coalesce(
            F.col("_vehicle_id"),
            F.lit(DESCONOCIDO_ID),
        ).cast("int").alias("vehicle_id"),
        F.coalesce(
            F.col("_product_id"),
            F.lit(DESCONOCIDO_ID),
        ).cast("int").alias("product_id"),
        F.coalesce(
            F.col("_client_id"),
            F.lit(DESCONOCIDO_ID),
        ).cast("int").alias("client_id"),
        F.coalesce(
            F.col("_businessunit_id"),
            F.lit(DESCONOCIDO_ID),
        ).cast("int").alias("businessunit_id"),
        F.coalesce(
            F.col("_scenario_id"),
            F.lit(DESCONOCIDO_ID),
        ).cast("int").alias("scenario_id"),
        "travelnumber_cd",
        "dispatchnumber_cd",
        "departure_dttm",
        "arrival_dttm",
        "volume_qty",
        "quantityamount_qty",
        "deleted_ind",
        "confirmed_ind",
        F.lit(load_process_id)
        .cast("bigint")
        .alias("load_process_id"),
    )


def validar_pre_escritura(
    origen: DataFrame,
    fact: DataFrame,
) -> None:
    filas_origen = origen.count()
    filas_fact = fact.count()

    if filas_origen != filas_fact:
        raise RuntimeError(
            "Los joins alteraron el grano: "
            "origen=%s fact=%s"
            % (filas_origen, filas_fact)
        )

    fk_cols = [
        "%s_id" % nombre
        for nombre in DIMENSIONES
    ]

    condicion_fk_nula = None

    for columna in fk_cols:
        actual = F.col(columna).isNull()
        condicion_fk_nula = (
            actual
            if condicion_fk_nula is None
            else condicion_fk_nula | actual
        )

    metricas = fact.agg(
        F.count("*").alias("filas"),
        F.countDistinct("dispatch_id").alias("ids"),
        F.coalesce(
            F.sum(
                F.when(
                    condicion_fk_nula,
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("fk_nulas"),
    ).collect()[0]

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError(
            "La fact preparada contiene dispatch_id duplicados"
        )

    if metricas["fk_nulas"]:
        raise RuntimeError(
            "La fact preparada contiene FK nulas"
        )

    desconocidos = fact.agg(
        *[
            F.coalesce(
                F.sum(
                    F.when(
                        F.col("%s_id" % nombre)
                        == F.lit(DESCONOCIDO_ID),
                        1,
                    ).otherwise(0)
                ),
                F.lit(0),
            ).alias(nombre)
            for nombre in DIMENSIONES
        ]
    ).collect()[0].asDict()

    log(
        "Filas con FK = -1              : %s"
        % desconocidos
    )


def escribir_y_validar(
    spark: SparkSession,
    origen: DataFrame,
    fact: DataFrame,
    load_process_id: int,
) -> None:
    validar_contrato_destino(spark)

    fact.writeTo(DESTINO).overwrite(F.lit(True))
    spark.catalog.refreshTable(DESTINO)

    destino = normalizar_columnas(
        spark.table(DESTINO)
    )

    fk_cols = [
        "%s_id" % nombre
        for nombre in DIMENSIONES
    ]

    condicion_fk_nula = None

    for columna in fk_cols:
        actual = F.col(columna).isNull()
        condicion_fk_nula = (
            actual
            if condicion_fk_nula is None
            else condicion_fk_nula | actual
        )

    metricas = destino.agg(
        F.count("*").alias("filas"),
        F.countDistinct("dispatch_id").alias("ids"),
        F.min("load_process_id").alias("min_load"),
        F.max("load_process_id").alias("max_load"),
        F.coalesce(
            F.sum(
                F.when(
                    condicion_fk_nula,
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("fk_nulas"),
    ).collect()[0]

    filas_origen = origen.count()

    if metricas["filas"] != filas_origen:
        raise RuntimeError(
            "Conteo final distinto: origen=%s destino=%s"
            % (filas_origen, metricas["filas"])
        )

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError(
            "dispatch_id no es único en Gold"
        )

    if metricas["fk_nulas"]:
        raise RuntimeError(
            "Gold contiene FK nulas"
        )

    if (
        metricas["min_load"] != load_process_id
        or metricas["max_load"] != load_process_id
    ):
        raise RuntimeError(
            "El overwrite no reemplazó completamente "
            "la carga anterior"
        )

    origen_ids = origen.select("dispatch_id")
    destino_ids = destino.select("dispatch_id")

    faltantes = origen_ids.join(
        destino_ids,
        "dispatch_id",
        "left_anti",
    ).limit(1).count()

    sobrantes = destino_ids.join(
        origen_ids,
        "dispatch_id",
        "left_anti",
    ).limit(1).count()

    if faltantes or sobrantes:
        raise RuntimeError(
            "Los dispatch_id de Gold no coinciden con Silver"
        )

    log("Filas finales Gold              : %s" % metricas["filas"])
    log("dispatch_id distintos Gold      : %s" % metricas["ids"])
    log(
        "load_process_id MIN/MAX         : %s / %s"
        % (
            metricas["min_load"],
            metricas["max_load"],
        )
    )


def main() -> int:
    spark = None
    cacheados: List[DataFrame] = []

    try:
        load_process_id = obtener_load_process_id()
        spark = crear_spark()

        log("=" * 72)
        log("OPTIMISTICA - GOLD - FT DISPATCH")
        log("Grano: una fila por Silver._id")
        log("load_process_id: %s" % load_process_id)
        log("=" * 72)

        origen = preparar_origen(spark).cache()
        cacheados.append(origen)

        lookups = {}

        for nombre in DIMENSIONES:
            lookup = leer_dimension(
                spark,
                nombre,
            ).cache()
            cacheados.append(lookup)
            lookups[nombre] = lookup

        fact = resolver_dimensiones(
            origen,
            lookups,
            load_process_id,
        ).cache()
        cacheados.append(fact)

        validar_pre_escritura(origen, fact)

        escribir_y_validar(
            spark,
            origen,
            fact,
            load_process_id,
        )

        log("=" * 72)
        log("CARGA FT DISPATCH OK")
        log("=" * 72)
        return 0

    except Exception as exc:
        log("ERROR en carga FT DISPATCH")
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
