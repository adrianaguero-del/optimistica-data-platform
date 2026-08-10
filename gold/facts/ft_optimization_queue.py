#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# =====================================================================================
# OPTIMISTICA - GOLD - FACT OPTIMIZATION QUEUE
#
# Fuente:
#   optimistica.colgappoptimizationqueue
#
# Destino:
#   optimistica.ind_ft_optimization_queue_optimistica
#
# Grano:
#   una fila por Silver._id.
#
# PK lógica:
#   optimization_queue_id = Silver._id.
#
# Atributo temporal por documento:
#   scenario_horizon_planning_dttm =
#       CAST(Silver.scenario_horizonplanningdate_raw AS TIMESTAMP).
#   Se ubica en la fact porque puede variar entre documentos del mismo escenario.
#
# Medida:
#   timespent_qty = Silver.timespent_minutes.
#   No se deriva ni carga una segunda medida desde startdate/enddate.
#
# Escritura:
#   reconstrucción completa mediante overwrite(F.lit(True)).
#   La condición TRUE reemplaza explícitamente todas las filas.
#
# Reglas de FK:
#   - clave natural nula/vacía: miembro desconocido -1;
#   - clave natural informada y no encontrada: FAIL;
#   - ninguna FK puede quedar NULL.
#
# Uso:
#   spark-submit ft_optimization_queue.py <load_process_id>
# =====================================================================================

import sys
import traceback
from typing import Dict, List, Sequence, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


ORIGEN = "optimistica.colgappoptimizationqueue"
DESTINO = "optimistica.ind_ft_optimization_queue_optimistica"

DESCONOCIDO_ID = -1
DESCONOCIDO_TEXTO = "N/A"

DIMENSIONES: Dict[str, Dict[str, str]] = {
    "scenario": {
        "tabla": "optimistica.ind_dim_scenario_optimistica",
        "id": "scenario_id",
        "nk": "scenario_cd",
        "source_nk": "_scenario_nk",
        "tipo_nk": "int",
    },
    "scenarioattached": {
        "tabla": "optimistica.ind_dim_scenarioattached_optimistica",
        "id": "scenarioattached_id",
        "nk": "scenarioattached_name_desc",
        "source_nk": "_scenarioattached_nk",
        "tipo_nk": "string",
    },
    "scope": {
        "tabla": "optimistica.ind_dim_scope_optimistica",
        "id": "scope_id",
        "nk": "scope_desc",
        "source_nk": "_scope_nk",
        "tipo_nk": "string",
    },
    "host": {
        "tabla": "optimistica.ind_dim_host_optimistica",
        "id": "host_id",
        "nk": "host_desc",
        "source_nk": "_host_nk",
        "tipo_nk": "string",
    },
    "status": {
        "tabla": "optimistica.ind_dim_status_optimistica",
        "id": "status_id",
        "nk": "status_desc",
        "source_nk": "_status_nk",
        "tipo_nk": "string",
    },
}

COLUMNAS_ORIGEN = (
    "_id",
    "scenario_id",
    "scenarioattached_name",
    "scope",
    "host",
    "status",
    "operationtype",
    "round",
    "checked",
    "startdate",
    "enddate",
    "scenario_horizonplanningdate_raw",
    "timespent_minutes",
    "lastoptimizationusermongoid",
    "dwdate",
    "dwentitypk",
)

CONTRATO_DESTINO: Sequence[Tuple[str, Tuple[str, ...]]] = (
    ("optimization_queue_id", ("string",)),
    ("scenario_id", ("int",)),
    ("scenarioattached_id", ("int",)),
    ("scope_id", ("int",)),
    ("host_id", ("int",)),
    ("status_id", ("int",)),
    ("operation_type_cd", ("string",)),
    ("round_cd", ("string",)),
    ("checked_ind", ("boolean",)),
    ("fecha_inicial_dttm", ("timestamp", "timestamp_ntz")),
    ("fecha_final_dttm", ("timestamp", "timestamp_ntz")),
    (
        "scenario_horizon_planning_dttm",
        ("timestamp", "timestamp_ntz"),
    ),
    ("timespent_qty", ("decimal(18,6)",)),
    ("last_optimization_user_cd", ("string",)),
    ("dw_dttm", ("timestamp", "timestamp_ntz")),
    ("dw_entity_pk_cd", ("string",)),
    ("load_process_id", ("bigint",)),
)


def log(mensaje: str) -> None:
    print(mensaje, flush=True)


def crear_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("Optimistica_Gold_FT_OPTIMIZATION_QUEUE")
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
    spark.conf.set(
        "spark.sql.legacy.timeParserPolicy",
        "CORRECTED",
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def obtener_load_process_id() -> int:
    if len(sys.argv) != 2:
        raise RuntimeError(
            "Uso: spark-submit "
            "ft_optimization_queue.py "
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

    horizonte_raw = texto_normalizado(
        "scenario_horizonplanningdate_raw"
    )

    preparado = df.select(
        texto_normalizado("_id").alias(
            "optimization_queue_id"
        ),
        F.col("scenario_id").cast("int").alias(
            "_scenario_nk"
        ),
        texto_normalizado(
            "scenarioattached_name"
        ).alias("_scenarioattached_nk"),
        texto_normalizado("scope").alias("_scope_nk"),
        texto_normalizado("host").alias("_host_nk"),
        texto_normalizado("status").alias("_status_nk"),
        texto_normalizado("operationtype").alias(
            "operation_type_cd"
        ),
        texto_normalizado("round").alias("round_cd"),
        F.col("checked").cast("boolean").alias(
            "checked_ind"
        ),
        F.col("startdate").cast("timestamp").alias(
            "fecha_inicial_dttm"
        ),
        F.col("enddate").cast("timestamp").alias(
            "fecha_final_dttm"
        ),
        horizonte_raw.alias("_scenario_horizon_raw"),
        horizonte_raw.cast("timestamp").alias(
            "scenario_horizon_planning_dttm"
        ),
        F.col("timespent_minutes")
        .cast("decimal(18,6)")
        .alias("timespent_qty"),
        texto_normalizado(
            "lastoptimizationusermongoid"
        ).alias("last_optimization_user_cd"),
        F.col("dwdate").cast("timestamp").alias(
            "dw_dttm"
        ),
        texto_normalizado("dwentitypk").alias(
            "dw_entity_pk_cd"
        ),
    )

    metricas = preparado.agg(
        F.count("*").alias("filas"),
        F.countDistinct(
            "optimization_queue_id"
        ).alias("ids"),
        F.countDistinct("round_cd").alias("rounds"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col(
                        "optimization_queue_id"
                    ).isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("ids_nulos"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("round_cd").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("rounds_nulos"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col(
                        "scenario_horizon_planning_dttm"
                    ).isNotNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("con_horizonte"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("_scenario_horizon_raw").isNotNull()
                    & F.col(
                        "scenario_horizon_planning_dttm"
                    ).isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("horizontes_invalidos"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("timespent_qty").isNotNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("con_timespent"),
    ).collect()[0]

    log("Filas Silver                    : %s" % metricas["filas"])
    log("IDs distintos                   : %s" % metricas["ids"])
    log("Rounds distintos                : %s" % metricas["rounds"])
    log(
        "Filas con horizonte           : %s"
        % metricas["con_horizonte"]
    )
    log(
        "Filas con timespent_qty        : %s"
        % metricas["con_timespent"]
    )

    if metricas["horizontes_invalidos"]:
        raise RuntimeError(
            "%s valores de "
            "scenario_horizonplanningdate_raw no pudieron "
            "convertirse a TIMESTAMP"
            % metricas["horizontes_invalidos"]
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

    if metricas["rounds_nulos"]:
        raise RuntimeError(
            "Existen round nulos o vacíos"
        )

    colisiones = preparado.filter(
        (
            F.col("_scenarioattached_nk")
            == F.lit(DESCONOCIDO_TEXTO)
        )
        | (
            F.col("_scope_nk")
            == F.lit(DESCONOCIDO_TEXTO)
        )
        | (
            F.col("_host_nk")
            == F.lit(DESCONOCIDO_TEXTO)
        )
        | (
            F.col("_status_nk")
            == F.lit(DESCONOCIDO_TEXTO)
        )
    ).limit(1).count()

    if colisiones:
        raise RuntimeError(
            "Silver usa N/A como clave natural real"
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
        "optimization_queue_id",
        F.coalesce(
            F.col("_scenario_id"),
            F.lit(DESCONOCIDO_ID),
        ).cast("int").alias("scenario_id"),
        F.coalesce(
            F.col("_scenarioattached_id"),
            F.lit(DESCONOCIDO_ID),
        ).cast("int").alias("scenarioattached_id"),
        F.coalesce(
            F.col("_scope_id"),
            F.lit(DESCONOCIDO_ID),
        ).cast("int").alias("scope_id"),
        F.coalesce(
            F.col("_host_id"),
            F.lit(DESCONOCIDO_ID),
        ).cast("int").alias("host_id"),
        F.coalesce(
            F.col("_status_id"),
            F.lit(DESCONOCIDO_ID),
        ).cast("int").alias("status_id"),
        "operation_type_cd",
        "round_cd",
        "checked_ind",
        "fecha_inicial_dttm",
        "fecha_final_dttm",
        "scenario_horizon_planning_dttm",
        "timespent_qty",
        "last_optimization_user_cd",
        "dw_dttm",
        "dw_entity_pk_cd",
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

    metricas = fact.agg(
        F.count("*").alias("filas"),
        F.countDistinct(
            "optimization_queue_id"
        ).alias("ids"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scenario_id").isNull()
                    | F.col(
                        "scenarioattached_id"
                    ).isNull()
                    | F.col("scope_id").isNull()
                    | F.col("host_id").isNull()
                    | F.col("status_id").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("fk_nulas"),
    ).collect()[0]

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError(
            "La fact preparada contiene IDs duplicados"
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

    metricas = destino.agg(
        F.count("*").alias("filas"),
        F.countDistinct(
            "optimization_queue_id"
        ).alias("ids"),
        F.countDistinct("round_cd").alias("rounds"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col(
                        "scenario_horizon_planning_dttm"
                    ).isNotNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("con_horizonte"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("timespent_qty").isNotNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("con_timespent"),
        F.min("load_process_id").alias("min_load"),
        F.max("load_process_id").alias("max_load"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scenario_id").isNull()
                    | F.col(
                        "scenarioattached_id"
                    ).isNull()
                    | F.col("scope_id").isNull()
                    | F.col("host_id").isNull()
                    | F.col("status_id").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("fk_nulas"),
    ).collect()[0]

    filas_origen = origen.count()
    horizontes_origen = origen.filter(
        F.col("scenario_horizon_planning_dttm").isNotNull()
    ).count()

    if metricas["filas"] != filas_origen:
        raise RuntimeError(
            "Conteo final distinto: origen=%s destino=%s"
            % (filas_origen, metricas["filas"])
        )

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError(
            "optimization_queue_id no es único"
        )

    if metricas["con_horizonte"] != horizontes_origen:
        raise RuntimeError(
            "Se perdieron valores de horizonte entre Silver y Gold"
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

    origen_ids = origen.select(
        "optimization_queue_id"
    )
    destino_ids = destino.select(
        "optimization_queue_id"
    )

    faltantes = origen_ids.join(
        destino_ids,
        "optimization_queue_id",
        "left_anti",
    ).limit(1).count()

    sobrantes = destino_ids.join(
        origen_ids,
        "optimization_queue_id",
        "left_anti",
    ).limit(1).count()

    if faltantes or sobrantes:
        raise RuntimeError(
            "Los IDs de Gold no coinciden con Silver"
        )

    log("Filas finales Gold              : %s" % metricas["filas"])
    log("IDs distintos Gold              : %s" % metricas["ids"])
    log("Rounds distintos Gold           : %s" % metricas["rounds"])
    log(
        "Filas con horizonte           : %s"
        % metricas["con_horizonte"]
    )
    log(
        "Filas con timespent_qty        : %s"
        % metricas["con_timespent"]
    )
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
        log("OPTIMISTICA - GOLD - FT OPTIMIZATION QUEUE")
        log("Grano: una fila por Silver._id")
        log("Horizonte: scenario_horizon_planning_dttm")
        log("Medida: timespent_qty")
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
        log("CARGA FT OPTIMIZATION QUEUE OK")
        log("=" * 72)
        return 0

    except Exception as exc:
        log("ERROR en carga FT OPTIMIZATION QUEUE")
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
