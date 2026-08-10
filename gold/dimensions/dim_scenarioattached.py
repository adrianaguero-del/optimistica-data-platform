#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# OPTIMISTICA - GOLD - DIM SCENARIOATTACHED (contrato v3 final)
#
# Fuente:
#   optimistica.colgappoptimizationqueue          (Silver, una fila por _id)
#   optimistica.ind_dim_scenario_optimistica      (para resolver scenario_id)
#
# Destino:
#   optimistica.ind_dim_scenarioattached_optimistica
#
# Grano:
#   una fila por TRIM(scenarioattached_name)
#
# Tipo:
#   SCD Tipo 1 selectivo.
#
# Cambios v2:
#   - scenario_id INT como FK resuelta contra ind_dim_scenario_optimistica;
#   - el estado queda como scenarioattached_status_desc STRING. Evidencia
#     2026-08-05: el dominio observado (Completed / Inprogress / NEW) es
#     disjunto del de ind_dim_status_optimistica (Feasible / Pending /
#     UserInterrupted), que representa el resultado del solver. Una FK
#     resolveria 0 coincidencias y haria fallar el 100% de las filas;
#   - horizon_planning queda fuera del contrato Gold;
#   - renombres: comment -> comments_desc, publishdate -> publishdate_dttm,
#     published -> published_ind.
#
# Reglas:
#   - name, status y published son obligatorios: si faltan, FAIL;
#   - comments y publishdate son opcionales y conservan NULL;
#   - name = 'N/A' en origen -> FAIL (colision con el miembro desconocido);
#   - mezcla NULL / no NULL de un atributo para un mismo nombre = conflicto;
#   - un nombre asociado a mas de un scenario = conflicto;
#   - scenario_cd nulo -> scenario_id = -1;
#   - scenario_cd informado sin match en la dimension Scenario -> FAIL;
#   - miembro desconocido: -1 / N/A / scenario_id = -1; se inserta por append
#     separado solo si falta, no participa del MERGE y no se reescribe.
#
# Dependencia:
#   ind_dim_scenario_optimistica debe estar recreada, cargada y validada
#   ANTES de ejecutar este job. Ya NO depende de ind_dim_status_optimistica.
#
# Concurrencia:
#   MAX(id) + ROW_NUMBER() exige un unico escritor.
#   No ejecutar dos instancias de este job en paralelo.
#
# Uso:
#   spark-submit dim_scenarioattached.py <load_process_id>

import sys
import traceback
from typing import Dict, List, Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


TABLA_ORIGEN = "optimistica.colgappoptimizationqueue"
TABLA_DIM_SCENARIO = "optimistica.ind_dim_scenario_optimistica"
TABLA_DESTINO = "optimistica.ind_dim_scenarioattached_optimistica"

CONTRATO_ORIGEN: Dict[str, Tuple[str, ...]] = {
    "scenario_id": ("int", "bigint"),
    "scenarioattached_name": ("string",),
    "scenarioattached_comment": ("string",),
    "scenarioattached_publishdate": ("timestamp", "timestamp_ntz"),
    "scenarioattached_published": ("boolean",),
    "scenarioattached_status": ("string",),
}

CONTRATO_DIM_SCENARIO: Dict[str, Tuple[str, ...]] = {
    "scenario_id": ("int",),
    "scenario_cd": ("int",),
}

CONTRATO_DESTINO: List[Tuple[str, Tuple[str, ...]]] = [
    ("scenarioattached_id", ("int",)),
    ("scenarioattached_name_desc", ("string",)),
    ("scenario_id", ("int",)),
    ("scenarioattached_status_desc", ("string",)),
    ("published_ind", ("boolean",)),
    ("publishdate_dttm", ("timestamp", "timestamp_ntz")),
    ("comments_desc", ("string",)),
    ("load_process_id", ("bigint",)),
]

ATRIBUTOS_SCD1 = [
    "scenario_id",
    "scenarioattached_status_desc",
    "published_ind",
    "publishdate_dttm",
    "comments_desc",
]

DESCONOCIDO_ID = -1
DESCONOCIDO_TEXTO = "N/A"
MAX_INT = 2_147_483_647


def log(mensaje: str) -> None:
    print(mensaje, flush=True)


def obtener_load_process_id() -> int:
    if len(sys.argv) != 2:
        raise RuntimeError(
            "Uso: spark-submit dim_scenarioattached.py "
            "<load_process_id>"
        )

    try:
        valor = int(sys.argv[1])
    except ValueError as exc:
        raise RuntimeError(
            "load_process_id debe ser numerico: %r" % sys.argv[1]
        ) from exc

    if valor <= 0:
        raise RuntimeError("load_process_id debe ser mayor que cero")

    return valor


def crear_sesion() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("Optimistica_Gold_DIM_SCENARIOATTACHED")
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
    nombres = [columna.lower() for columna in df.columns]

    if len(nombres) != len(set(nombres)):
        raise RuntimeError(
            "Hay columnas duplicadas al normalizar a minusculas"
        )

    return df.toDF(*nombres)


def validar_contrato(
    tabla: str,
    df: DataFrame,
    contrato: Dict[str, Tuple[str, ...]],
) -> None:
    tipos = dict(esquema_de(df))
    errores = []

    for columna, admitidos in contrato.items():
        if columna not in tipos:
            errores.append("falta %s" % columna)
        elif tipos[columna] not in admitidos:
            errores.append(
                "%s es %s; se esperaba %s"
                % (columna, tipos[columna], " o ".join(admitidos))
            )

    if errores:
        for error in errores:
            log("  contrato %s: %s" % (tabla, error))

        raise RuntimeError("%s no cumple el contrato esperado" % tabla)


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
                    "%s es %s; se esperaba %s"
                    % (columna, tipos[columna], " o ".join(admitidos))
                )

    if errores:
        log("Esquema real: %s" % real)
        log("Contrato esperado: %s" % CONTRATO_DESTINO)

        for error in errores:
            log("  contrato destino: %s" % error)

        raise RuntimeError("La tabla destino no cumple el contrato")


def leer_origen(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_ORIGEN):
        raise RuntimeError("No existe %s" % TABLA_ORIGEN)

    df = normalizar_columnas(spark.table(TABLA_ORIGEN))
    validar_contrato(TABLA_ORIGEN, df, CONTRATO_ORIGEN)

    preparado = df.select(
        F.col("scenario_id").cast("int").alias("scenario_cd"),
        F.trim(F.col("scenarioattached_name")).alias(
            "scenarioattached_name_desc"
        ),
        F.trim(F.col("scenarioattached_status")).alias(
            "scenarioattached_status_desc"
        ),
        F.col("scenarioattached_published").alias("published_ind"),
        F.col("scenarioattached_publishdate")
        .cast("timestamp")
        .alias("publishdate_dttm"),
        F.when(
            F.col("scenarioattached_comment").isNull()
            | (F.trim(F.col("scenarioattached_comment")) == ""),
            F.lit(None).cast("string"),
        )
        .otherwise(F.trim(F.col("scenarioattached_comment")))
        .alias("comments_desc"),
    )

    metricas = preparado.agg(
        F.count(F.lit(1)).alias("filas"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scenarioattached_name_desc").isNull()
                    | (F.col("scenarioattached_name_desc") == ""),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("sin_nombre"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scenarioattached_name_desc")
                    == F.lit(DESCONOCIDO_TEXTO),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("colisiones_na"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scenarioattached_status_desc").isNull()
                    | (F.col("scenarioattached_status_desc") == ""),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("sin_status"),
        F.coalesce(
            F.sum(
                F.when(F.col("published_ind").isNull(), 1).otherwise(0)
            ),
            F.lit(0),
        ).alias("sin_published"),
        F.coalesce(
            F.sum(
                F.when(F.col("scenario_cd").isNull(), 1).otherwise(0)
            ),
            F.lit(0),
        ).alias("scenario_nulo"),
        F.coalesce(
            F.sum(
                F.when(F.col("comments_desc").isNull(), 1).otherwise(0)
            ),
            F.lit(0),
        ).alias("sin_comment"),
        F.coalesce(
            F.sum(
                F.when(F.col("publishdate_dttm").isNull(), 1).otherwise(0)
            ),
            F.lit(0),
        ).alias("sin_publishdate"),
    ).collect()[0]

    log("Filas leidas de Silver          : %s" % metricas["filas"])
    log("Comments opcionales NULL        : %s" % metricas["sin_comment"])
    log("Publishdate opcionales NULL     : %s" % metricas["sin_publishdate"])
    log("scenario_cd nulos (iran a -1)   : %s" % metricas["scenario_nulo"])

    if metricas["colisiones_na"]:
        raise RuntimeError(
            "%s filas traen scenarioattached_name = %r, valor reservado "
            "para el miembro desconocido"
            % (metricas["colisiones_na"], DESCONOCIDO_TEXTO)
        )

    colisiones_status_na = preparado.filter(
        F.col("scenarioattached_status_desc")
        == F.lit(DESCONOCIDO_TEXTO)
    ).count()

    if colisiones_status_na:
        raise RuntimeError(
            "%s filas traen scenarioattached_status = %r, valor reservado "
            "para el miembro desconocido"
            % (colisiones_status_na, DESCONOCIDO_TEXTO)
        )

    obligatorios = {
        "scenarioattached_name": metricas["sin_nombre"],
        "scenarioattached_status": metricas["sin_status"],
        "scenarioattached_published": metricas["sin_published"],
    }

    errores = [
        "%s=%s" % (campo, cantidad)
        for campo, cantidad in obligatorios.items()
        if cantidad
    ]

    if errores:
        raise RuntimeError(
            "Atributos obligatorios ausentes: %s" % ", ".join(errores)
        )

    return preparado


def construir_catalogo(df: DataFrame) -> DataFrame:
    por_nombre = df.groupBy("scenarioattached_name_desc").agg(
        F.countDistinct("scenario_cd").alias("escenarios"),
        F.coalesce(
            F.sum(
                F.when(F.col("scenario_cd").isNull(), 1).otherwise(0)
            ),
            F.lit(0),
        ).alias("escenarios_nulos"),
        F.countDistinct("scenarioattached_status_desc").alias(
            "status_distintos"
        ),
        F.countDistinct("published_ind").alias("published_distintos"),
        F.countDistinct("publishdate_dttm").alias(
            "publicaciones_no_nulas"
        ),
        F.coalesce(
            F.sum(
                F.when(F.col("publishdate_dttm").isNull(), 1).otherwise(0)
            ),
            F.lit(0),
        ).alias("publicaciones_nulas"),
        F.countDistinct("comments_desc").alias("comments_no_nulos"),
        F.coalesce(
            F.sum(
                F.when(F.col("comments_desc").isNull(), 1).otherwise(0)
            ),
            F.lit(0),
        ).alias("comments_nulos"),
    )

    conflictos = por_nombre.filter(
        (F.col("escenarios") > 1)
        | (
            (F.col("escenarios") == 1)
            & (F.col("escenarios_nulos") > 0)
        )
        | (F.col("status_distintos") > 1)
        | (F.col("published_distintos") > 1)
        | (F.col("publicaciones_no_nulas") > 1)
        | (
            (F.col("publicaciones_no_nulas") == 1)
            & (F.col("publicaciones_nulas") > 0)
        )
        | (F.col("comments_no_nulos") > 1)
        | (
            (F.col("comments_no_nulos") == 1)
            & (F.col("comments_nulos") > 0)
        )
    )

    cantidad = conflictos.count()

    if cantidad:
        for fila in (
            conflictos.orderBy("scenarioattached_name_desc")
            .limit(50)
            .collect()
        ):
            log("  conflicto: %s" % (fila,))

        raise RuntimeError(
            "%s nombres ScenarioAttached presentan conflictos" % cantidad
        )

    return df.groupBy("scenarioattached_name_desc").agg(
        F.max("scenario_cd").alias("scenario_cd"),
        F.max("scenarioattached_status_desc").alias(
            "scenarioattached_status_desc"
        ),
        F.max("published_ind").alias("published_ind"),
        F.max("publishdate_dttm").alias("publishdate_dttm"),
        F.max("comments_desc").alias("comments_desc"),
    )


def leer_y_validar_dim_scenario(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_DIM_SCENARIO):
        raise RuntimeError(
            "No existe %s. Debe estar recreada y cargada antes de "
            "ejecutar este job" % TABLA_DIM_SCENARIO
        )

    completa = normalizar_columnas(
        spark.table(TABLA_DIM_SCENARIO)
    )
    validar_contrato(
        TABLA_DIM_SCENARIO,
        completa,
        CONTRATO_DIM_SCENARIO,
    )

    df = completa.select(
        F.col("scenario_id").cast("int").alias("scenario_id"),
        F.col("scenario_cd").cast("int").alias("scenario_cd"),
    )

    metricas = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.countDistinct("scenario_id").alias("ids"),
        F.countDistinct("scenario_cd").alias("codigos"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scenario_id").isNull()
                    | F.col("scenario_cd").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("claves_nulas"),
        F.coalesce(
            F.sum(
                F.when(
                    (F.col("scenario_id") == F.lit(DESCONOCIDO_ID))
                    & (F.col("scenario_cd") == F.lit(DESCONOCIDO_ID)),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("desconocido_correcto"),
        F.coalesce(
            F.sum(
                F.when(
                    (
                        (F.col("scenario_id") == F.lit(DESCONOCIDO_ID))
                        & (F.col("scenario_cd") != F.lit(DESCONOCIDO_ID))
                    )
                    | (
                        (F.col("scenario_id") != F.lit(DESCONOCIDO_ID))
                        & (F.col("scenario_cd") == F.lit(DESCONOCIDO_ID))
                    ),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("desconocido_inconsistente"),
        F.coalesce(
            F.sum(
                F.when(
                    (F.col("scenario_id") != F.lit(DESCONOCIDO_ID))
                    & (
                        (F.col("scenario_id") <= F.lit(0))
                        | (F.col("scenario_cd") <= F.lit(0))
                    ),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("positivos_invalidos"),
    ).collect()[0]

    if metricas["filas"] == 0:
        raise RuntimeError("%s esta vacia" % TABLA_DIM_SCENARIO)

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError(
            "%s tiene scenario_id duplicados" % TABLA_DIM_SCENARIO
        )

    if metricas["codigos"] != metricas["filas"]:
        raise RuntimeError(
            "%s tiene scenario_cd duplicados" % TABLA_DIM_SCENARIO
        )

    if metricas["claves_nulas"]:
        raise RuntimeError(
            "%s contiene scenario_id o scenario_cd nulos"
            % TABLA_DIM_SCENARIO
        )

    if metricas["desconocido_correcto"] != 1:
        raise RuntimeError(
            "%s debe contener exactamente el miembro -1 / -1"
            % TABLA_DIM_SCENARIO
        )

    if metricas["desconocido_inconsistente"]:
        raise RuntimeError(
            "%s contiene un miembro desconocido inconsistente"
            % TABLA_DIM_SCENARIO
        )

    if metricas["positivos_invalidos"]:
        raise RuntimeError(
            "%s contiene escenarios reales con claves no positivas"
            % TABLA_DIM_SCENARIO
        )

    log(
        "Dimension Scenario validada     : %s filas" % metricas["filas"]
    )

    return df


def resolver_scenario_id(
    catalogo: DataFrame,
    dim_scenario: DataFrame,
) -> DataFrame:
    positivos = dim_scenario.filter(
        F.col("scenario_id") > 0
    ).select(
        F.col("scenario_id").alias("dim_scenario_id"),
        F.col("scenario_cd").alias("dim_scenario_cd"),
    )

    unido = catalogo.join(
        positivos,
        catalogo["scenario_cd"] == positivos["dim_scenario_cd"],
        how="left",
    )

    resuelto = unido.select(
        F.col("scenarioattached_name_desc"),
        F.col("scenario_cd"),
        F.when(
            F.col("scenario_cd").isNull(),
            F.lit(DESCONOCIDO_ID),
        )
        .otherwise(F.col("dim_scenario_id"))
        .cast("int")
        .alias("scenario_id"),
        F.col("scenarioattached_status_desc"),
        F.col("published_ind"),
        F.col("publishdate_dttm"),
        F.col("comments_desc"),
    )

    if resuelto.count() != catalogo.count():
        raise RuntimeError(
            "El join contra la dimension Scenario altero la cardinalidad"
        )

    sin_match = resuelto.filter(
        F.col("scenario_cd").isNotNull()
        & F.col("scenario_id").isNull()
    )

    cantidad_sin_match = sin_match.count()

    if cantidad_sin_match:
        for fila in (
            sin_match.select(
                "scenarioattached_name_desc",
                "scenario_cd",
            )
            .orderBy("scenarioattached_name_desc")
            .limit(50)
            .collect()
        ):
            log("  sin match en dim Scenario: %s" % (fila,))

        raise RuntimeError(
            "%s nombres tienen scenario_cd informado sin correspondencia "
            "en %s" % (cantidad_sin_match, TABLA_DIM_SCENARIO)
        )

    resueltos_a_desconocido = resuelto.filter(
        F.col("scenario_id") == F.lit(DESCONOCIDO_ID)
    ).count()

    log(
        "Nombres con scenario_id = -1    : %s" % resueltos_a_desconocido
    )

    return resuelto.drop("scenario_cd")


def leer_y_validar_destino(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_DESTINO):
        raise RuntimeError("No existe %s" % TABLA_DESTINO)

    validar_contrato_destino(spark)

    df = normalizar_columnas(
        spark.table(TABLA_DESTINO)
    ).select(
        "scenarioattached_id",
        "scenarioattached_name_desc",
        "scenario_id",
        "scenarioattached_status_desc",
        "published_ind",
        "publishdate_dttm",
        "comments_desc",
        "load_process_id",
    )

    metricas = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.countDistinct("scenarioattached_id").alias("ids"),
        F.countDistinct("scenarioattached_name_desc").alias("nombres"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scenarioattached_id").isNull()
                    | F.col("scenarioattached_name_desc").isNull()
                    | (F.trim(F.col("scenarioattached_name_desc")) == "")
                    | F.col("scenario_id").isNull()
                    | F.col("scenarioattached_status_desc").isNull()
                    | (F.trim(F.col("scenarioattached_status_desc")) == "")
                    | F.col("published_ind").isNull()
                    | F.col("load_process_id").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("invalidas"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scenarioattached_id")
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
                        F.col("scenarioattached_id")
                        == F.lit(DESCONOCIDO_ID)
                    )
                    & (
                        (
                            F.col("scenarioattached_name_desc")
                            != F.lit(DESCONOCIDO_TEXTO)
                        )
                        | (
                            F.col("scenarioattached_status_desc")
                            != F.lit(DESCONOCIDO_TEXTO)
                        )
                        | (
                            F.col("scenario_id")
                            != F.lit(DESCONOCIDO_ID)
                        )
                        | F.col("published_ind")
                        | F.col("publishdate_dttm").isNotNull()
                        | F.col("comments_desc").isNotNull()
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
                        F.col("scenarioattached_id")
                        != F.lit(DESCONOCIDO_ID)
                    )
                    & (
                        (
                            F.col("scenarioattached_name_desc")
                            == F.lit(DESCONOCIDO_TEXTO)
                        )
                        | (
                            F.col("scenarioattached_status_desc")
                            == F.lit(DESCONOCIDO_TEXTO)
                        )
                    ),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("valor_reservado_mal_usado"),
        F.coalesce(
            F.sum(
                F.when(
                    (
                        F.col("scenarioattached_id")
                        != F.lit(DESCONOCIDO_ID)
                    )
                    & (F.col("scenarioattached_id") <= F.lit(0)),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("ids_fuera_de_rango"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("load_process_id") <= F.lit(0),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("load_invalidos"),
    ).collect()[0]

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError("scenarioattached_id duplicados")

    if metricas["nombres"] != metricas["filas"]:
        raise RuntimeError("scenarioattached_name_desc duplicados")

    if metricas["invalidas"]:
        raise RuntimeError(
            "La dimension contiene atributos obligatorios nulos o vacios"
        )

    if metricas["desconocidos"] > 1:
        raise RuntimeError("Hay mas de un miembro desconocido")

    if metricas["desconocido_alterado"]:
        raise RuntimeError(
            "La fila -1 no cumple N/A / N/A / scenario_id=-1 / "
            "published=false / opcionales NULL"
        )

    if metricas["valor_reservado_mal_usado"]:
        raise RuntimeError(
            "El valor reservado N/A aparece en un miembro real"
        )

    if metricas["ids_fuera_de_rango"]:
        raise RuntimeError("Hay IDs no positivos distintos de -1")

    if metricas["load_invalidos"]:
        raise RuntimeError("Hay load_process_id no positivos")

    return df


def asegurar_desconocido(
    spark: SparkSession,
    destino: DataFrame,
    load_process_id: int,
) -> bool:
    existe = (
        destino.filter(
            F.col("scenarioattached_id") == F.lit(DESCONOCIDO_ID)
        )
        .limit(1)
        .count()
    )

    if existe:
        log("Miembro desconocido             : ya existe")
        return False

    schema = StructType(
        [
            StructField("scenarioattached_id", IntegerType(), False),
            StructField(
                "scenarioattached_name_desc", StringType(), False
            ),
            StructField("scenario_id", IntegerType(), False),
            StructField(
                "scenarioattached_status_desc", StringType(), False
            ),
            StructField("published_ind", BooleanType(), False),
            StructField("publishdate_dttm", TimestampType(), True),
            StructField("comments_desc", StringType(), True),
            StructField("load_process_id", LongType(), False),
        ]
    )

    fila = spark.createDataFrame(
        [
            (
                DESCONOCIDO_ID,
                DESCONOCIDO_TEXTO,
                DESCONOCIDO_ID,
                DESCONOCIDO_TEXTO,
                False,
                None,
                None,
                load_process_id,
            )
        ],
        schema=schema,
    )

    fila.writeTo(TABLA_DESTINO).append()
    spark.catalog.refreshTable(TABLA_DESTINO)

    log("Miembro desconocido             : insertado")
    return True


def preparar_merge(
    catalogo: DataFrame,
    destino: DataFrame,
    load_process_id: int,
) -> Tuple[DataFrame, int, int]:
    actuales = destino.select(
        "scenarioattached_id",
        "scenarioattached_name_desc",
        "scenario_id",
        "scenarioattached_status_desc",
        "published_ind",
        "publishdate_dttm",
        "comments_desc",
    )

    nuevos = catalogo.join(
        actuales.select("scenarioattached_name_desc"),
        on="scenarioattached_name_desc",
        how="left_anti",
    )

    condicion_cambio = None

    for atributo in ATRIBUTOS_SCD1:
        distinta = ~F.col("src.%s" % atributo).eqNullSafe(
            F.col("dst.%s" % atributo)
        )
        condicion_cambio = (
            distinta
            if condicion_cambio is None
            else (condicion_cambio | distinta)
        )

    cambiados = (
        catalogo.alias("src")
        .join(
            actuales.alias("dst"),
            on="scenarioattached_name_desc",
            how="inner",
        )
        .filter(condicion_cambio)
        .select(
            F.col("dst.scenarioattached_id").alias(
                "scenarioattached_id"
            ),
            F.col("scenarioattached_name_desc"),
            F.col("src.scenario_id").alias("scenario_id"),
            F.col("src.scenarioattached_status_desc").alias(
                "scenarioattached_status_desc"
            ),
            F.col("src.published_ind").alias("published_ind"),
            F.col("src.publishdate_dttm").alias("publishdate_dttm"),
            F.col("src.comments_desc").alias("comments_desc"),
            F.lit(load_process_id)
            .cast("bigint")
            .alias("load_process_id"),
        )
    )

    cantidad_nuevos = nuevos.count()
    cantidad_cambios = cambiados.count()

    max_id = (
        destino.filter(F.col("scenarioattached_id") > 0)
        .agg(
            F.coalesce(
                F.max("scenarioattached_id"), F.lit(0)
            ).alias("max_id")
        )
        .collect()[0]["max_id"]
    )

    if max_id + cantidad_nuevos > MAX_INT:
        raise RuntimeError("La asignacion de IDs excede INT")

    nuevos_con_id = (
        nuevos.withColumn(
            "scenarioattached_id",
            (
                F.row_number().over(
                    Window.orderBy("scenarioattached_name_desc")
                )
                + F.lit(max_id)
            ).cast("int"),
        )
        .withColumn(
            "load_process_id",
            F.lit(load_process_id).cast("bigint"),
        )
        .select(
            "scenarioattached_id",
            "scenarioattached_name_desc",
            "scenario_id",
            "scenarioattached_status_desc",
            "published_ind",
            "publishdate_dttm",
            "comments_desc",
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
    cantidad: int,
) -> None:
    if cantidad == 0:
        log(
            "Sin ScenarioAttached nuevos ni modificados. "
            "No se ejecuta MERGE."
        )
        return

    fuente.createOrReplaceTempView(
        "tmp_ind_dim_scenarioattached_optimistica"
    )

    spark.sql(
        f"""
        MERGE INTO {TABLA_DESTINO} AS target
        USING tmp_ind_dim_scenarioattached_optimistica AS source
          ON target.scenarioattached_name_desc =
             source.scenarioattached_name_desc

        WHEN MATCHED THEN UPDATE SET
            target.scenario_id = source.scenario_id,
            target.scenarioattached_status_desc =
                source.scenarioattached_status_desc,
            target.published_ind = source.published_ind,
            target.publishdate_dttm = source.publishdate_dttm,
            target.comments_desc = source.comments_desc,
            target.load_process_id = source.load_process_id

        WHEN NOT MATCHED THEN INSERT (
            scenarioattached_id,
            scenarioattached_name_desc,
            scenario_id,
            scenarioattached_status_desc,
            published_ind,
            publishdate_dttm,
            comments_desc,
            load_process_id
        ) VALUES (
            source.scenarioattached_id,
            source.scenarioattached_name_desc,
            source.scenario_id,
            source.scenarioattached_status_desc,
            source.published_ind,
            source.publishdate_dttm,
            source.comments_desc,
            source.load_process_id
        )
        """
    )


def validar_resultado(
    spark: SparkSession,
    catalogo: DataFrame,
    dim_scenario: DataFrame,
) -> None:
    spark.catalog.refreshTable(TABLA_DESTINO)
    destino = leer_y_validar_destino(spark)

    desconocidos = destino.filter(
        F.col("scenarioattached_id") == F.lit(DESCONOCIDO_ID)
    ).count()

    if desconocidos != 1:
        raise RuntimeError(
            "Debe existir exactamente un miembro desconocido"
        )

    faltantes = catalogo.join(
        destino.select("scenarioattached_name_desc"),
        on="scenarioattached_name_desc",
        how="left_anti",
    ).count()

    if faltantes:
        raise RuntimeError(
            "%s ScenarioAttached no quedaron en la dimension" % faltantes
        )

    condicion_diferencia = None

    for atributo in ATRIBUTOS_SCD1:
        distinta = ~F.col("src.%s" % atributo).eqNullSafe(
            F.col("dst.%s" % atributo)
        )
        condicion_diferencia = (
            distinta
            if condicion_diferencia is None
            else (condicion_diferencia | distinta)
        )

    diferencias = (
        catalogo.alias("src")
        .join(
            destino.alias("dst"),
            on="scenarioattached_name_desc",
            how="inner",
        )
        .filter(condicion_diferencia)
        .count()
    )

    if diferencias:
        raise RuntimeError(
            "%s ScenarioAttached quedaron con atributos distintos "
            "de Silver" % diferencias
        )

    huerfanos = (
        destino.select("scenario_id")
        .distinct()
        .join(
            dim_scenario.select("scenario_id"),
            on="scenario_id",
            how="left_anti",
        )
        .count()
    )

    if huerfanos:
        raise RuntimeError(
            "%s valores de scenario_id no existen en %s"
            % (huerfanos, TABLA_DIM_SCENARIO)
        )

    log("Filas finales en dimension      : %s" % destino.count())


def main() -> int:
    spark = None
    cacheados = []

    try:
        load_process_id = obtener_load_process_id()
        spark = crear_sesion()

        log("=" * 68)
        log("OPTIMISTICA - GOLD - DIM SCENARIOATTACHED (v3 final)")
        log("version Spark  : %s" % spark.version)
        log("load_process_id: %s" % load_process_id)
        log("origen         : %s" % TABLA_ORIGEN)
        log("dim scenario   : %s" % TABLA_DIM_SCENARIO)
        log("destino        : %s" % TABLA_DESTINO)
        log("=" * 68)

        origen = leer_origen(spark).cache()
        cacheados.append(origen)

        if origen.count() == 0:
            raise RuntimeError("La tabla Silver no contiene registros")

        catalogo_crudo = construir_catalogo(origen).cache()
        cacheados.append(catalogo_crudo)

        log(
            "ScenarioAttached distintos      : %s"
            % catalogo_crudo.count()
        )

        dim_scenario = leer_y_validar_dim_scenario(spark).cache()
        cacheados.append(dim_scenario)

        catalogo = resolver_scenario_id(
            catalogo_crudo,
            dim_scenario,
        ).cache()
        cacheados.append(catalogo)

        destino = leer_y_validar_destino(spark).cache()
        cacheados.append(destino)

        if asegurar_desconocido(spark, destino, load_process_id):
            destino.unpersist()
            cacheados.remove(destino)

            spark.catalog.refreshTable(TABLA_DESTINO)
            destino = leer_y_validar_destino(spark).cache()
            cacheados.append(destino)

        fuente, nuevos, cambios = preparar_merge(
            catalogo,
            destino,
            load_process_id,
        )

        fuente = fuente.cache()
        cacheados.append(fuente)
        filas_merge = fuente.count()

        log("ScenarioAttached nuevos         : %s" % nuevos)
        log("ScenarioAttached modificados    : %s" % cambios)
        log("Filas enviadas al MERGE         : %s" % filas_merge)

        ejecutar_merge(spark, fuente, filas_merge)
        validar_resultado(spark, catalogo, dim_scenario)

        log("=" * 68)
        log("CARGA DIM SCENARIOATTACHED OK")
        log("=" * 68)
        return 0

    except Exception as exc:
        log("ERROR en carga DIM SCENARIOATTACHED")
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
