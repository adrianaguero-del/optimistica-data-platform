#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# OPTIMISTICA - GOLD - DIM SCENARIO (v2)
#
# Fuentes:
#   optimistica.colgappoptimizationqueue
#   optimistica.colgdispatchs
#
# Destino:
#   optimistica.ind_dim_scenario_optimistica
#
# scenario_id = clave sustituta Gold
# scenario_cd = scenario_id/scenarioid natural de los origenes
#
# Cambios v2 respecto de la version anterior:
#   1) scenario_horizon_planning_dttm SALE del contrato [CONFIRMADO 2026-08-05].
#      Evidencia del run 202608050004: 700 de 701 escenarios presentan 24
#      valores distintos (uno por corrida horaria). El campo describe la
#      corrida, no el escenario. Se evalua su incorporacion a la fact.
#      El dato permanece disponible en Silver
#      (columna scenario_horizonplanningdate_raw, STRING).
#   2) Corregido el bug de formato al imprimir conflictos: un Row de Spark
#      es una tupla, por lo que "%s" % fila usa sus campos como argumentos.
#      Se usa "%s" % (fila,).
#
# Pendientes NO aplicados en esta version (requieren aprobacion previa):
#   - validar el contrato de origen por nombre + tipo (hoy solo por nombre);
#   - re-verificar en validar_resultado la igualdad de atributos contra el
#     catalogo despues del MERGE;
#   - revisar el relleno con 'N/A' de context/description en miembros reales;
#   - revisar el FAIL ante scenario_id nulo en origen (Product se alineo a
#     excluir + FK -1).
#
# Concurrencia:
#   MAX(id) + ROW_NUMBER() exige un unico escritor.
#
# Uso:
#   spark-submit dim_scenario.py <load_process_id>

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


TABLA_QUEUE = "optimistica.colgappoptimizationqueue"
TABLA_DISPATCH = "optimistica.colgdispatchs"
TABLA_DESTINO = "optimistica.ind_dim_scenario_optimistica"

CONTRATO_DESTINO = [
    ("scenario_id", ("int",)),
    ("scenario_cd", ("int",)),
    ("scenario_name_desc", ("string",)),
    ("scenario_context_desc", ("string",)),
    ("scenario_description_desc", ("string",)),
    ("load_process_id", ("bigint",)),
]

DESCONOCIDO_ID = -1
DESCONOCIDO_CD = -1
DESCONOCIDO_TEXTO = "N/A"
MAX_INT = 2_147_483_647


def log(mensaje: str) -> None:
    print(mensaje, flush=True)


def parametro_load_process_id() -> int:
    if len(sys.argv) != 2:
        raise RuntimeError(
            "Uso: spark-submit dim_scenario.py "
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


def crear_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("Optimistica_Gold_DIM_SCENARIO")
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


def normalizar(df: DataFrame) -> DataFrame:
    return df.toDF(*[columna.lower() for columna in df.columns])


def validar_columnas(
    tabla: str,
    df: DataFrame,
    requeridas: set,
) -> None:
    faltantes = sorted(requeridas - set(df.columns))

    if faltantes:
        raise RuntimeError(
            "%s no contiene: %s"
            % (tabla, ", ".join(faltantes))
        )


def texto_limpio(nombre: str):
    valor = F.trim(F.col(nombre).cast("string"))
    return F.when(
        valor.isNull() | (valor == ""),
        F.lit(DESCONOCIDO_TEXTO),
    ).otherwise(valor)


def leer_queue(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_QUEUE):
        raise RuntimeError("No existe %s" % TABLA_QUEUE)

    df = normalizar(spark.table(TABLA_QUEUE))
    validar_columnas(
        TABLA_QUEUE,
        df,
        {
            "scenario_id",
            "scenario_name",
            "scenario_context",
            "scenario_description",
        },
    )

    faltantes_texto = df.agg(
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scenario_name").isNull()
                    | (F.trim(F.col("scenario_name")) == ""),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("nombres"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scenario_context").isNull()
                    | (F.trim(F.col("scenario_context")) == ""),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("contextos"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scenario_description").isNull()
                    | (F.trim(F.col("scenario_description")) == ""),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("descripciones"),
    ).collect()[0]

    if faltantes_texto["nombres"]:
        raise RuntimeError(
            "%s filas de Queue tienen scenario_name nulo o vacío"
            % faltantes_texto["nombres"]
        )

    if faltantes_texto["contextos"]:
        log(
            "Queue sin scenario_context      : %s (se usa N/A)"
            % faltantes_texto["contextos"]
        )

    if faltantes_texto["descripciones"]:
        log(
            "Queue sin scenario_description  : %s (se usa N/A)"
            % faltantes_texto["descripciones"]
        )

    preparado = df.select(
        F.col("scenario_id").cast("int").alias("scenario_cd"),
        texto_limpio("scenario_name").alias(
            "scenario_name_desc"
        ),
        texto_limpio("scenario_context").alias(
            "scenario_context_desc"
        ),
        texto_limpio("scenario_description").alias(
            "scenario_description_desc"
        ),
    )

    invalidos = preparado.filter(
        F.col("scenario_cd").isNull()
        | (F.col("scenario_cd") <= 0)
    ).count()

    if invalidos:
        raise RuntimeError(
            "%s filas de Queue tienen scenario_id inválido"
            % invalidos
        )

    conflictos = (
        preparado.groupBy("scenario_cd")
        .agg(
            F.countDistinct("scenario_name_desc").alias("nombres"),
            F.countDistinct("scenario_context_desc").alias(
                "contextos"
            ),
            F.countDistinct("scenario_description_desc").alias(
                "descripciones"
            ),
        )
        .filter(
            (F.col("nombres") > 1)
            | (F.col("contextos") > 1)
            | (F.col("descripciones") > 1)
        )
    )

    cantidad_conflictos = conflictos.count()

    if cantidad_conflictos:
        for fila in conflictos.orderBy("scenario_cd").limit(50).collect():
            log("  conflicto Queue: %s" % (fila,))

        raise RuntimeError(
            "%s escenarios presentan atributos contradictorios"
            % cantidad_conflictos
        )

    return (
        preparado.groupBy("scenario_cd")
        .agg(
            F.max("scenario_name_desc").alias(
                "scenario_name_desc"
            ),
            F.max("scenario_context_desc").alias(
                "scenario_context_desc"
            ),
            F.max("scenario_description_desc").alias(
                "scenario_description_desc"
            ),
        )
    )


def leer_dispatch(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_DISPATCH):
        raise RuntimeError("No existe %s" % TABLA_DISPATCH)

    df = normalizar(spark.table(TABLA_DISPATCH))
    validar_columnas(
        TABLA_DISPATCH,
        df,
        {"scenarioid"},
    )

    preparado = df.select(
        F.col("scenarioid").cast("int").alias("scenario_cd")
    )

    invalidos = preparado.filter(
        F.col("scenario_cd").isNull()
        | (F.col("scenario_cd") <= 0)
    ).count()

    if invalidos:
        raise RuntimeError(
            "%s filas de Dispatch tienen scenarioid inválido"
            % invalidos
        )

    return preparado.dropDuplicates(["scenario_cd"])


def construir_catalogo(
    queue: DataFrame,
    dispatch: DataFrame,
) -> DataFrame:
    solo_dispatch = (
        dispatch.join(
            queue.select("scenario_cd"),
            on="scenario_cd",
            how="left_anti",
        )
        .withColumn(
            "scenario_name_desc",
            F.lit(DESCONOCIDO_TEXTO),
        )
        .withColumn(
            "scenario_context_desc",
            F.lit(DESCONOCIDO_TEXTO),
        )
        .withColumn(
            "scenario_description_desc",
            F.lit(DESCONOCIDO_TEXTO),
        )
    )

    return queue.unionByName(solo_dispatch)


def esquema(df: DataFrame) -> List[Tuple[str, str]]:
    return [
        (campo.name.lower(), campo.dataType.simpleString().lower())
        for campo in df.schema.fields
    ]


def leer_destino(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_DESTINO):
        raise RuntimeError("No existe %s" % TABLA_DESTINO)

    df = spark.table(TABLA_DESTINO)

    esquema_real = esquema(df)
    nombres_reales = [nombre for nombre, _ in esquema_real]
    nombres_esperados = [
        nombre for nombre, _ in CONTRATO_DESTINO
    ]

    errores_contrato = []

    if nombres_reales != nombres_esperados:
        errores_contrato.append(
            "columnas u orden distintos"
        )
    else:
        tipos_reales = dict(esquema_real)

        for columna, tipos_admitidos in CONTRATO_DESTINO:
            if tipos_reales[columna] not in tipos_admitidos:
                errores_contrato.append(
                    "%s es %s y se esperaba %s"
                    % (
                        columna,
                        tipos_reales[columna],
                        " o ".join(tipos_admitidos),
                    )
                )

    if errores_contrato:
        log("Esquema real    : %s" % esquema_real)
        log("Contrato esperado: %s" % CONTRATO_DESTINO)

        for error in errores_contrato:
            log("  contrato destino: %s" % error)

        raise RuntimeError(
            "La tabla destino no cumple el contrato"
        )

    df = df.select(
        "scenario_id",
        "scenario_cd",
        "scenario_name_desc",
        "scenario_context_desc",
        "scenario_description_desc",
        "load_process_id",
    )

    metricas = df.agg(
        F.count("*").alias("filas"),
        F.countDistinct("scenario_id").alias("ids"),
        F.countDistinct("scenario_cd").alias("codigos"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("scenario_id").isNull()
                    | F.col("scenario_cd").isNull()
                    | F.col("scenario_name_desc").isNull()
                    | F.col("scenario_context_desc").isNull()
                    | F.col("scenario_description_desc").isNull()
                    | F.col("load_process_id").isNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("invalidas"),
        F.coalesce(
            F.sum(
                F.when(
                    (F.col("scenario_id") != DESCONOCIDO_ID)
                    & (F.col("scenario_id") <= 0),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("ids_invalidos"),
    ).collect()[0]

    if metricas["ids"] != metricas["filas"]:
        raise RuntimeError("scenario_id duplicados")

    if metricas["codigos"] != metricas["filas"]:
        raise RuntimeError("scenario_cd duplicados")

    if metricas["invalidas"]:
        raise RuntimeError(
            "La dimensión tiene claves, textos o load_process_id nulos"
        )

    if metricas["ids_invalidos"]:
        raise RuntimeError(
            "Hay scenario_id no positivos distintos de -1"
        )

    desconocidos = df.filter(
        F.col("scenario_id") == DESCONOCIDO_ID
    ).collect()

    if len(desconocidos) > 1:
        raise RuntimeError(
            "Hay más de un miembro desconocido"
        )

    if desconocidos:
        fila = desconocidos[0]
        if (
            fila["scenario_cd"] != DESCONOCIDO_CD
            or fila["scenario_name_desc"] != DESCONOCIDO_TEXTO
            or fila["scenario_context_desc"] != DESCONOCIDO_TEXTO
            or fila["scenario_description_desc"]
            != DESCONOCIDO_TEXTO
        ):
            raise RuntimeError(
                "El miembro desconocido no cumple el contrato"
            )

    return df


def asegurar_desconocido(
    spark: SparkSession,
    destino: DataFrame,
    load_process_id: int,
) -> bool:
    existe = destino.filter(
        F.col("scenario_id") == DESCONOCIDO_ID
    ).limit(1).count()

    if existe:
        log("Miembro desconocido             : ya existe")
        return False

    schema = StructType(
        [
            StructField("scenario_id", IntegerType(), False),
            StructField("scenario_cd", IntegerType(), False),
            StructField("scenario_name_desc", StringType(), False),
            StructField(
                "scenario_context_desc",
                StringType(),
                False,
            ),
            StructField(
                "scenario_description_desc",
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
                DESCONOCIDO_CD,
                DESCONOCIDO_TEXTO,
                DESCONOCIDO_TEXTO,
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


def preparar_merge(
    catalogo: DataFrame,
    destino: DataFrame,
    load_process_id: int,
):
    base = destino.select(
        "scenario_id",
        "scenario_cd",
        "scenario_name_desc",
        "scenario_context_desc",
        "scenario_description_desc",
    )

    nuevos = catalogo.join(
        base.select("scenario_cd"),
        on="scenario_cd",
        how="left_anti",
    )

    cambiados = (
        catalogo.alias("src")
        .join(
            base.alias("dst"),
            on="scenario_cd",
            how="inner",
        )
        .filter(
            (~F.col("src.scenario_name_desc").eqNullSafe(
                F.col("dst.scenario_name_desc")
            ))
            | (~F.col("src.scenario_context_desc").eqNullSafe(
                F.col("dst.scenario_context_desc")
            ))
            | (~F.col("src.scenario_description_desc").eqNullSafe(
                F.col("dst.scenario_description_desc")
            ))
        )
        .select(
            F.col("dst.scenario_id").alias("scenario_id"),
            F.col("scenario_cd"),
            F.col("src.scenario_name_desc").alias(
                "scenario_name_desc"
            ),
            F.col("src.scenario_context_desc").alias(
                "scenario_context_desc"
            ),
            F.col("src.scenario_description_desc").alias(
                "scenario_description_desc"
            ),
            F.lit(load_process_id)
            .cast("bigint")
            .alias("load_process_id"),
        )
    )

    cantidad_nuevos = nuevos.count()
    cantidad_cambios = cambiados.count()

    max_id = (
        destino.filter(F.col("scenario_id") > 0)
        .agg(
            F.coalesce(
                F.max("scenario_id"),
                F.lit(0),
            ).alias("max_id")
        )
        .collect()[0]["max_id"]
    )

    if max_id + cantidad_nuevos > MAX_INT:
        raise RuntimeError(
            "La asignación de scenario_id excede INT"
        )

    nuevos_con_id = (
        nuevos.withColumn(
            "scenario_id",
            (
                F.row_number().over(
                    Window.orderBy("scenario_cd")
                )
                + F.lit(max_id)
            ).cast("int"),
        )
        .withColumn(
            "load_process_id",
            F.lit(load_process_id).cast("bigint"),
        )
        .select(
            "scenario_id",
            "scenario_cd",
            "scenario_name_desc",
            "scenario_context_desc",
            "scenario_description_desc",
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
        log("Sin escenarios nuevos ni modificados. No se ejecuta MERGE.")
        return

    fuente.createOrReplaceTempView(
        "tmp_ind_dim_scenario_optimistica"
    )

    spark.sql(
        f"""
        MERGE INTO {TABLA_DESTINO} AS target
        USING tmp_ind_dim_scenario_optimistica AS source
          ON target.scenario_cd = source.scenario_cd

        WHEN MATCHED THEN UPDATE SET
            target.scenario_name_desc =
                source.scenario_name_desc,
            target.scenario_context_desc =
                source.scenario_context_desc,
            target.scenario_description_desc =
                source.scenario_description_desc,
            target.load_process_id =
                source.load_process_id

        WHEN NOT MATCHED THEN INSERT (
            scenario_id,
            scenario_cd,
            scenario_name_desc,
            scenario_context_desc,
            scenario_description_desc,
            load_process_id
        ) VALUES (
            source.scenario_id,
            source.scenario_cd,
            source.scenario_name_desc,
            source.scenario_context_desc,
            source.scenario_description_desc,
            source.load_process_id
        )
        """
    )


def validar_resultado(
    spark: SparkSession,
    catalogo: DataFrame,
) -> None:
    spark.catalog.refreshTable(TABLA_DESTINO)
    destino = leer_destino(spark)

    if destino.filter(
        F.col("scenario_id") == DESCONOCIDO_ID
    ).count() != 1:
        raise RuntimeError(
            "Debe existir exactamente un miembro desconocido"
        )

    faltantes = catalogo.join(
        destino.select("scenario_cd"),
        on="scenario_cd",
        how="left_anti",
    ).count()

    if faltantes:
        raise RuntimeError(
            "%s escenarios no quedaron en la dimensión"
            % faltantes
        )

    log("Filas finales en dimensión      : %s" % destino.count())


def main() -> int:
    spark = None
    cacheados = []

    try:
        load_process_id = parametro_load_process_id()
        spark = crear_spark()

        log("=" * 68)
        log("OPTIMISTICA - GOLD - DIM SCENARIO (v2)")
        log("load_process_id: %s" % load_process_id)
        log("=" * 68)

        queue = leer_queue(spark).cache()
        cacheados.append(queue)

        dispatch = leer_dispatch(spark).cache()
        cacheados.append(dispatch)

        catalogo = construir_catalogo(
            queue,
            dispatch,
        ).cache()
        cacheados.append(catalogo)

        log("Escenarios Queue                : %s" % queue.count())
        log("Escenarios Dispatch             : %s" % dispatch.count())
        log("Catálogo compartido             : %s" % catalogo.count())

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

        fuente, nuevos, cambios = preparar_merge(
            catalogo,
            destino,
            load_process_id,
        )
        fuente = fuente.cache()
        cacheados.append(fuente)
        cantidad = fuente.count()

        log("Escenarios nuevos               : %s" % nuevos)
        log("Escenarios modificados          : %s" % cambios)
        log("Filas enviadas al MERGE         : %s" % cantidad)

        ejecutar_merge(spark, fuente, cantidad)
        validar_resultado(spark, catalogo)

        log("=" * 68)
        log("CARGA DIM SCENARIO OK")
        log("=" * 68)
        return 0

    except Exception as exc:
        log("ERROR en carga DIM SCENARIO")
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
