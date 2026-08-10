#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# OPTIMISTICA - ColDispatchs - STG (Bronze) -> CLEANSED (Silver)
# Grano: una fila por _id. Reconstruccion completa desde todo STG.
# Uso: spark-submit optimistica_colgdispatchs_stg_to_cle.py <load_process_id>
#
# DIFERENCIAS CONTRA optimistica_stg_to_cle.py
#   contrato          30 columnas          ->  65 columnas
#   conversion unidad timespent HH:MM:SS   ->  ninguna (tiempos ya en minutos)
#   campo a no exponer scenario_horizon..  ->  ninguno
#   columna derivada  ninguna              ->  objectid_created_at
#   desempate         batch_id, dwdate,    ->  batch_id (unico criterio:
#                     dwentitypk               ColDispatchs no tiene dwdate)
#
# Se conserva sin cambios: las tres configs de Spark, la validacion de
# contrato por posicion y tipo, la firma con to_json y la relectura posterior.

import sys
import traceback

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


TABLA_ORIGEN = "optimistica.colgdispatchs_stg"
TABLA_DESTINO = "optimistica.colgdispatchs"

# Orden y tipos exactos del CREATE TABLE. INSERT OVERWRITE escribe por
# posicion, por eso se valida tambien el tipo.
# Iceberg mapea el TIMESTAMP de Hive a timestamp sin zona = timestamp_ntz.
# Verificado sobre la tabla real en CDE (Spark 3.5.4). En el Workbench, que
# corre Spark 3.2, las mismas columnas se leen como "timestamp" porque
# timestamp_ntz no existe antes de Spark 3.4: esta validacion NO corre ahi.
SCHEMA_DESTINO_ESPERADO = [
    ("_id", "string"),
    ("type", "string"),
    ("parentid", "string"),
    ("createdat", "timestamp_ntz"),
    ("lastmodified", "string"),
    ("code", "string"),
    ("terminal", "string"),
    ("chargegiver", "string"),
    ("center", "string"),
    ("travelnumber", "string"),
    ("dispatchnumber", "string"),
    ("receivenumber", "string"),
    ("sendnumber", "string"),
    ("departuredate", "timestamp_ntz"),
    ("departuredateterminal", "timestamp_ntz"),
    ("arrivaldate", "timestamp_ntz"),
    ("confirmeddeparturedateterminal", "string"),
    ("confirmedarrivaldate", "string"),
    ("client", "string"),
    ("customername", "string"),
    ("customerapies", "string"),
    ("productcode", "string"),
    ("product", "string"),
    ("shipmentid", "string"),
    ("vehicle", "string"),
    ("scenarioid", "int"),
    ("volume", "int"),
    ("originalvolume", "int"),
    ("availabilityid", "string"),
    ("terminalcontacttime", "decimal(18,6)"),
    ("terminalloadtime", "decimal(18,6)"),
    ("terminaltraveltime", "decimal(18,6)"),
    ("shipmentvolume", "int"),
    ("traveltoclienttime", "decimal(18,6)"),
    ("clientcontacttime", "decimal(18,6)"),
    ("clientlaboratorytime", "decimal(18,6)"),
    ("clientloadtime", "decimal(18,6)"),
    ("clientunloadtime", "decimal(18,6)"),
    ("departure", "timestamp_ntz"),
    ("quantityamount", "int"),
    ("quantityunit", "string"),
    ("opnumber", "string"),
    ("traderepresentative", "string"),
    ("areadescription", "string"),
    ("businessunit", "string"),
    ("action", "string"),
    ("deleted", "boolean"),
    ("rejected", "boolean"),
    ("confirmed", "boolean"),
    ("deviation", "boolean"),
    ("fromdeviation", "boolean"),
    ("imported", "boolean"),
    ("integration", "boolean"),
    ("user", "string"),
    ("hassinergy", "boolean"),
    ("hassinergymanual", "boolean"),
    ("dropsnumber", "int"),
    ("interplant", "boolean"),
    ("isgap", "boolean"),
    ("traveltype", "string"),
    ("routestopinfo", "string"),
    ("objectid_created_at", "timestamp_ntz"),
    ("batch_id", "timestamp_ntz"),
    ("load_process_id", "bigint"),
    ("silver_processed_at", "timestamp_ntz"),
]
COLUMNAS_DESTINO = [n for n, _ in SCHEMA_DESTINO_ESPERADO]

# Las 61 columnas crudas de la coleccion mas batch_id. En Bronze son todas
# STRING salvo batch_id.
COLUMNAS_ORIGEN = [
    "_id", "type", "parentid", "createdat", "lastmodified", "code",
    "terminal", "chargegiver", "center", "travelnumber", "dispatchnumber",
    "receivenumber", "sendnumber", "departuredate", "departuredateterminal",
    "arrivaldate", "confirmeddeparturedateterminal", "confirmedarrivaldate",
    "client", "customername", "customerapies", "productcode", "product",
    "shipmentid", "vehicle", "scenarioid", "volume", "originalvolume",
    "availabilityid", "terminalcontacttime", "terminalloadtime",
    "terminaltraveltime", "shipmentvolume", "traveltoclienttime",
    "clientcontacttime", "clientlaboratorytime", "clientloadtime",
    "clientunloadtime", "departure", "quantityamount", "quantityunit",
    "opnumber", "traderepresentative", "areadescription", "businessunit",
    "action", "deleted", "rejected", "confirmed", "deviation",
    "fromdeviation", "imported", "integration", "user", "hassinergy",
    "hassinergymanual", "dropsnumber", "interplant", "isgap", "traveltype",
    "routestopinfo", "batch_id",
]

COLUMNAS_FIRMA = [c for c in COLUMNAS_ORIGEN if c not in {"_id", "batch_id"}]

# Las 30 columnas que cambian de tipo. Las 31 restantes del origen quedan
# STRING y pasan sin tocar.
COLUMNAS_TIMESTAMP = [
    "createdat", "departuredate", "departuredateterminal", "arrivaldate",
    "departure",
]
COLUMNAS_INT = [
    "scenarioid", "volume", "originalvolume", "shipmentvolume",
    "quantityamount", "dropsnumber",
]
COLUMNAS_DECIMAL = [
    "terminalcontacttime", "terminalloadtime", "terminaltraveltime",
    "traveltoclienttime", "clientcontacttime", "clientlaboratorytime",
    "clientloadtime", "clientunloadtime",
]
COLUMNAS_BOOLEAN = [
    "deleted", "rejected", "confirmed", "deviation", "fromdeviation",
    "imported", "integration", "hassinergy", "hassinergymanual",
    "interplant", "isgap",
]
COLUMNAS_TIPADAS = (
    COLUMNAS_TIMESTAMP + COLUMNAS_INT + COLUMNAS_DECIMAL + COLUMNAS_BOOLEAN
)

# Tipo destino de cada conversion, solo para que el mensaje de error diga a
# que se estaba intentando convertir y no solo que fallo.
TIPO_OBJETIVO = dict(
    [(c, "TIMESTAMP") for c in COLUMNAS_TIMESTAMP]
    + [(c, "INT") for c in COLUMNAS_INT]
    + [(c, "DECIMAL(18,6)") for c in COLUMNAS_DECIMAL]
    + [(c, "BOOLEAN") for c in COLUMNAS_BOOLEAN]
)

# Sufijo de las columnas tipadas intermedias. No colisiona con ningun nombre
# del origen ni del destino.
SUF = "_tip"

# No recortar la lista: GetMongo de ColDispatchs entrega milisegundos
# (2025-09-30T19:14:30.485Z) y el de Optimistica no (2025-09-17T20:18:51Z).
# El patron X interpreta el offset ISO-8601, incluida la Z, como zona real.
FORMATOS_FECHA = [
    "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSX",
    "yyyy-MM-dd'T'HH:mm:ss.SSSSSSX",
    "yyyy-MM-dd'T'HH:mm:ss.SSSX",
    "yyyy-MM-dd'T'HH:mm:ssX",
    "yyyy-MM-dd'T'HH:mm:ss.SSSSSSS",
    "yyyy-MM-dd'T'HH:mm:ss.SSSSSS",
    "yyyy-MM-dd'T'HH:mm:ss.SSS",
    "yyyy-MM-dd'T'HH:mm:ss",
    "yyyy-MM-dd HH:mm:ss.SSS",
    "yyyy-MM-dd HH:mm:ss",
]

# 24 caracteres hexadecimales. Si no matchea, CONV devuelve 0 y
# objectid_created_at quedaria en 1970-01-01 sin ningun error.
PATRON_OBJECTID = r"^[0-9a-fA-F]{24}$"


def log(msg):
    print(msg, flush=True)


def obtener_load_process_id() -> int:
    # Siempre viene del disparo (NiFi -> CDE): permite rastrear una corrida
    # desde el orquestador hasta Silver y evita que un reintento genere otro.
    # OJO: el job de Bronze recibe una FECHA, este recibe un ENTERO. Si NiFi
    # cruza los bodies, este script corta aca con mensaje claro.
    if len(sys.argv) != 2:
        raise RuntimeError(
            "Uso: spark-submit optimistica_colgdispatchs_stg_to_cle.py <load_process_id>"
        )
    try:
        valor = int(sys.argv[1])
    except ValueError as exc:
        raise RuntimeError(
            "load_process_id debe ser numerico: %r" % sys.argv[1]
        ) from exc
    if valor <= 0:
        raise RuntimeError("load_process_id debe ser mayor que cero: %s" % valor)
    return valor


def crear_sesion() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("Optimistica_ColDispatchs_STG_to_CLEANSED")
        .enableHiveSupport()
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.iceberg.spark.SparkSessionCatalog",
        )
        .config("spark.sql.catalog.spark_catalog.type", "hive")
        .getOrCreate()
    )
    # timeZone: timestamp_ntz no guarda zona; sin UTC los valores quedan en la
    #   hora local del cluster.
    # ansi.enabled: con ANSI activo un cast invalido corta el job en lugar de
    #   devolver NULL, y este script necesita el NULL para poder contarlo.
    # timeParserPolicy: sin CORRECTED un formato que no matchea lanza excepcion
    #   en vez de NULL, y el coalesce de FORMATOS_FECHA muere en el primero.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    spark.sparkContext.setLogLevel("WARN")
    return spark


def esquema_de(df: DataFrame):
    return [
        (c.name.lower(), c.dataType.simpleString().lower())
        for c in df.schema.fields
    ]


def validar_contrato(real, etiqueta):
    if real == SCHEMA_DESTINO_ESPERADO:
        return
    for i in range(max(len(real), len(SCHEMA_DESTINO_ESPERADO))):
        a = real[i] if i < len(real) else None
        b = SCHEMA_DESTINO_ESPERADO[i] if i < len(SCHEMA_DESTINO_ESPERADO) else None
        if a != b:
            log("   pos %-3s %s=%-45s ESPERADO=%s" % (i, etiqueta, a, b))
    raise RuntimeError("%s no coincide con el contrato de Silver" % etiqueta)


def leer_stg(spark: SparkSession) -> DataFrame:
    if not spark.catalog.tableExists(TABLA_ORIGEN):
        raise RuntimeError("No existe %s" % TABLA_ORIGEN)

    # Los nombres de Mongo son PascalCase (ArrivalDate, CustomerName) y en la
    # tabla quedan en minuscula: normalizar evita falsos negativos.
    df = spark.table(TABLA_ORIGEN)
    df = df.toDF(*[c.lower() for c in df.columns])

    faltantes = sorted(set(COLUMNAS_ORIGEN) - set(df.columns))
    if faltantes:
        raise RuntimeError("Faltan columnas en %s: %s" % (TABLA_ORIGEN, faltantes))

    # Tambien se cortan las columnas de mas: es el mismo criterio que usa
    # validar_esquemas en el job de Bronze. Una columna nueva en STG significa
    # que el origen cambio y hay que decidir que hacer con ella, no ignorarla.
    extras = sorted(set(df.columns) - set(COLUMNAS_ORIGEN))
    if extras:
        raise RuntimeError(
            "Columnas no esperadas en %s: %s" % (TABLA_ORIGEN, extras)
        )

    # Proyeccion explicita: fija el orden y deja fuera cualquier cosa que
    # llegue despues por evolucion de esquema.
    return df.select(*COLUMNAS_ORIGEN)


def a_timestamp(col: str):
    valor = F.trim(F.col(col))
    return F.coalesce(*[F.to_timestamp(valor, f) for f in FORMATOS_FECHA])


def a_numero(col: str, tipo: str):
    # trim antes del cast: " 37 " no castea a int, "37" si.
    return F.trim(F.col(col)).cast(tipo)


def a_booleano(col: str):
    # NO se usa cast("boolean"): Spark ademas de true/false acepta
    # t/f/y/n/yes/no/1/0 y los interpreta en silencio. El serializador .NET
    # que alimenta la coleccion emite siempre "true"/"false", asi que
    # cualquier otro valor es una anomalia del origen y tiene que cortar el
    # job, no ser reinterpretada.
    valor = F.lower(F.trim(F.col(col)))
    return (
        F.when(valor == F.lit("true"), F.lit(True))
        .when(valor == F.lit("false"), F.lit(False))
        .otherwise(F.lit(None))
        .cast("boolean")
    )


def objectid_a_timestamp(col: str):
    # Los primeros 4 bytes de un ObjectId son el epoch Unix de creacion.
    # Es la unica fecha tecnica que ColDispatchs trae del origen: la coleccion
    # no tiene DWDate y el modelo estrella exige Dw_Dttm en el fact.
    segundos = F.conv(F.substring(F.col(col), 1, 8), 16, 10).cast("bigint")
    return F.timestamp_seconds(segundos)


def firma_fila(columnas):
    # to_json y no concat_ws: concat_ws omite NULL y un separador podria
    # aparecer dentro de los campos de texto libre (routestopinfo trae JSON
    # con comas, comillas y llaves).
    valores = [F.col(c).cast("string") for c in columnas]
    return F.sha2(F.to_json(F.array(*valores)), 256)


def tipar(df: DataFrame) -> DataFrame:
    # Cada columna tipada se agrega con sufijo en vez de pisar la original:
    # validar_datos necesita las dos para comparar "el origen traia algo" contra
    # "el cast devolvio NULL".
    for c in COLUMNAS_TIMESTAMP:
        df = df.withColumn(c + SUF, a_timestamp(c))
    for c in COLUMNAS_INT:
        df = df.withColumn(c + SUF, a_numero(c, "int"))
    for c in COLUMNAS_DECIMAL:
        df = df.withColumn(c + SUF, a_numero(c, "decimal(18,6)"))
    for c in COLUMNAS_BOOLEAN:
        df = df.withColumn(c + SUF, a_booleano(c))
    df = df.withColumn("objectid_created_at" + SUF, objectid_a_timestamp("_id"))
    return df


def validar_datos(df: DataFrame) -> None:
    # Las 30 conversiones mas los controles de clave, en UNA sola agregacion:
    # un recorrido de STG en lugar de uno por control.
    def contar(cond, alias):
        return F.sum(F.when(cond, 1).otherwise(0)).alias(alias)

    def no_parseado(c):
        # El origen traia un valor no vacio y el cast devolvio NULL.
        return (
            F.col(c).isNotNull()
            & (F.trim(F.col(c)) != "")
            & F.col(c + SUF).isNull()
        )

    expresiones = [contar(no_parseado(c), "np_" + c) for c in COLUMNAS_TIPADAS]
    expresiones += [
        contar(F.col("_id").isNull() | (F.trim(F.col("_id")) == ""), "sin_id"),
        contar(
            F.col("_id").isNotNull()
            & (F.trim(F.col("_id")) != "")
            & (~F.col("_id").rlike(PATRON_OBJECTID)),
            "id_no_hex",
        ),
        contar(F.col("batch_id").isNull(), "sin_batch"),
        contar(F.col("objectid_created_at" + SUF).isNull(), "sin_objectid_ts"),
        contar(
            F.col("arrivaldate" + SUF) < F.col("departuredate" + SUF),
            "llegada_antes_de_salida",
        ),
        # routestopinfo es el unico campo que pasa por el script Groovy de
        # NiFi. Si esa serializacion se rompe, el string deja de ser JSON
        # valido y nadie se entera hasta que Gold intente desanidarlo.
        contar(
            F.col("routestopinfo").isNotNull()
            & (F.trim(F.col("routestopinfo")) != "")
            & F.get_json_object(F.col("routestopinfo"), "$").isNull(),
            "routestopinfo_invalido",
        ),
    ]

    r = df.agg(*expresiones).collect()[0]

    # Un valor no vacio que no parsea corta el job: un NULL silencioso es peor
    # que un job fallido (asi paso desapercibido el bug del Date Format
    # durante meses en Optimistica).
    # Se listan TODAS las columnas fallidas antes de cortar: si el origen
    # cambio de formato, conviene ver el alcance completo en una sola corrida
    # en vez de descubrirlo de a una.
    fallidas = [(c, r["np_" + c]) for c in COLUMNAS_TIPADAS if r["np_" + c]]
    if fallidas:
        for c, n in fallidas:
            log("   %-32s %6s valores no convertibles a %s"
                % (c, n, TIPO_OBJETIVO[c]))
        raise RuntimeError(
            "%s columnas con valores que no se pudieron tipar" % len(fallidas)
        )

    if r["sin_id"]:
        raise RuntimeError("%s filas sin _id" % r["sin_id"])

    # CONV sobre un valor no hexadecimal devuelve 0 sin fallar, y
    # objectid_created_at quedaria en 1970-01-01. Se corta antes.
    if r["id_no_hex"]:
        raise RuntimeError(
            "%s filas con _id que no es un ObjectId de 24 hexadecimales"
            % r["id_no_hex"]
        )

    # batch_id es el unico criterio de seleccion entre lotes.
    if r["sin_batch"]:
        raise RuntimeError("%s filas sin batch_id" % r["sin_batch"])

    if r["sin_objectid_ts"]:
        raise RuntimeError(
            "%s filas sin objectid_created_at derivable" % r["sin_objectid_ts"]
        )

    # No corta: el dato es el que es. Pero una llegada anterior a la salida
    # indica fechas invertidas en el origen o un problema de zona horaria.
    if r["llegada_antes_de_salida"]:
        log("AVISO: %s filas con arrivaldate anterior a departuredate"
            % r["llegada_antes_de_salida"])

    # AVISO y no error a proposito: falta confirmar que get_json_object con
    # path "$" devuelva no-NULL sobre un array JSON en la raiz, que es la
    # forma que tiene routestopinfo. Si diera NULL sobre datos validos, un
    # raise dejaria el job caido por un falso positivo.
    # Cuando la primera corrida informe 0, cambiar este bloque por raise.
    if r["routestopinfo_invalido"]:
        log("AVISO: %s filas con routestopinfo no vacio que no parsea como "
            "JSON (verificar si es dato roto o falso positivo del control)"
            % r["routestopinfo_invalido"])


def deduplicar_mismo_batch(df: DataFrame) -> DataFrame:
    # Dentro de un mismo _id + batch_id: si el contenido es identico se
    # colapsa, si difiere se corta por ambiguedad. No se elige un ganador
    # arbitrario.
    df_f = df.withColumn("_firma", firma_fila(COLUMNAS_FIRMA))

    conflictos = (
        df_f.groupBy("_id", "batch_id")
        .agg(F.countDistinct("_firma").alias("n"))
        .filter(F.col("n") > 1)
    )
    n = conflictos.count()
    if n > 0:
        for fila in conflictos.limit(10).collect():
            log("   conflicto -> %s" % fila)
        raise RuntimeError(
            "%s claves _id + batch_id con mas de una version distinta" % n
        )

    return df_f.dropDuplicates(["_id", "batch_id", "_firma"]).drop("_firma")


def seleccionar_por_id(df: DataFrame) -> DataFrame:
    # batch_id es el unico criterio. ColDispatchs no tiene dwdate ni
    # dwentitypk, y objectid_created_at NO sirve de desempate: se deriva del
    # propio _id, asi que dentro de la particion vale siempre lo mismo.
    # El paso anterior ya garantizo unicidad dentro de _id + batch_id.
    ventana = Window.partitionBy("_id").orderBy(
        F.col("batch_id").desc_nulls_last()
    )
    return (
        df.withColumn("_rn", F.row_number().over(ventana))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def agregar_derivadas(df: DataFrame, load_process_id: int) -> DataFrame:
    # Las columnas tipadas pisan a las originales recien aca, y se castean a
    # timestamp_ntz: to_timestamp, timestamp_seconds y current_timestamp
    # devuelven el tipo CON zona y la tabla espera el tipo SIN zona.
    for c in COLUMNAS_TIMESTAMP:
        df = df.withColumn(c, F.col(c + SUF).cast("timestamp_ntz"))
    for c in COLUMNAS_INT + COLUMNAS_DECIMAL + COLUMNAS_BOOLEAN:
        df = df.withColumn(c, F.col(c + SUF))

    return (
        df
        # Unica columna derivada del CONTENIDO del origen. Las otras tres son
        # trazabilidad del pipeline.
        .withColumn("objectid_created_at",
                    F.col("objectid_created_at" + SUF).cast("timestamp_ntz"))
        .withColumn("batch_id", F.col("batch_id").cast("timestamp_ntz"))
        .withColumn("load_process_id", F.lit(load_process_id).cast("bigint"))
        .withColumn("silver_processed_at",
                    F.current_timestamp().cast("timestamp_ntz"))
        .select(*COLUMNAS_DESTINO)
    )


def escribir(spark: SparkSession, df: DataFrame) -> None:
    df.createOrReplaceTempView("tmp_coldispatchs_silver")
    # Backticks obligatorios: `user`, `type` y `action` chocan con palabras
    # reservadas del parser SQL de Spark.
    cols = ", ".join("`%s`" % c for c in COLUMNAS_DESTINO)
    spark.sql(
        "INSERT OVERWRITE TABLE %s SELECT %s FROM tmp_coldispatchs_silver"
        % (TABLA_DESTINO, cols)
    )


def validar_resultado(spark: SparkSession, esperadas: int, load_process_id: int):
    # Relee desde el storage: si INSERT OVERWRITE se comportara como append,
    # aca se detecta.
    # Si esta validacion falla, el snapshot ya quedo confirmado. Revertir con:
    #   SELECT snapshot_id, committed_at FROM <tabla>.snapshots ORDER BY 2 DESC;
    #   CALL spark_catalog.system.rollback_to_snapshot('<tabla>', <snapshot>);
    df = spark.table(TABLA_DESTINO)

    r = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.countDistinct("_id").alias("ids"),
        F.sum(
            F.when(F.col("load_process_id") == F.lit(load_process_id), 0)
            .otherwise(1)
        ).alias("de_otra_corrida"),
        F.sum(
            F.when(F.col("objectid_created_at").isNull(), 1).otherwise(0)
        ).alias("sin_objectid_ts"),
        # Métricas descriptivas solamente. No se afirma una clave lógica
        # de línea porque todavía no fue confirmada por negocio.
        F.countDistinct("travelnumber").alias("viajes"),
        F.countDistinct("scenarioid").alias("escenarios"),
    ).collect()[0]

    if r["filas"] != esperadas:
        raise RuntimeError(
            "Escritas %s filas, esperadas %s" % (r["filas"], esperadas)
        )
    if r["ids"] != r["filas"]:
        raise RuntimeError(
            "Silver no quedo con una fila por _id: %s filas, %s ids"
            % (r["filas"], r["ids"])
        )
    # Afirmacion directa de que INSERT OVERWRITE reemplazo y no agrego: si
    # sobrevivio una fila de una corrida anterior, tiene otro load_process_id.
    if r["de_otra_corrida"]:
        raise RuntimeError(
            "%s filas quedaron con un load_process_id distinto de %s: "
            "el OVERWRITE no reemplazo todo"
            % (r["de_otra_corrida"], load_process_id)
        )
    # objectid_created_at es la Dw_Dttm del fact: no puede quedar en NULL.
    if r["sin_objectid_ts"]:
        raise RuntimeError(
            "%s filas quedaron sin objectid_created_at" % r["sin_objectid_ts"]
        )
    return r


def main() -> int:
    spark = None
    cacheados = []

    try:
        load_process_id = obtener_load_process_id()
        spark = crear_sesion()

        log("=" * 60)
        log("OPTIMISTICA - ColDispatchs - STG TO CLEANSED")
        log("version Spark   : %s" % spark.version)
        log("load_process_id : %s" % load_process_id)
        log("timeZone        : %s"
            % spark.conf.get("spark.sql.session.timeZone"))
        log("=" * 60)

        if not spark.catalog.tableExists(TABLA_DESTINO):
            raise RuntimeError("No existe %s" % TABLA_DESTINO)
        validar_contrato(esquema_de(spark.table(TABLA_DESTINO)), "TABLA")

        df_stg = leer_stg(spark)
        df_tipado = tipar(df_stg).cache()
        cacheados.append(df_tipado)

        filas_origen = df_tipado.count()
        log("Filas en STG    : %s" % filas_origen)

        # Silver se reconstruye desde TODO STG: vacia significa que nunca se
        # cargo o fue truncada, no que ayer no hubo despachos.
        if filas_origen == 0:
            raise RuntimeError("STG vacia. Se aborta sin modificar Silver.")

        validar_datos(df_tipado)

        df_dedup = deduplicar_mismo_batch(df_tipado).cache()
        cacheados.append(df_dedup)

        filas_dedup = df_dedup.count()

        df_por_id = seleccionar_por_id(df_dedup).cache()
        cacheados.append(df_por_id)

        ids_origen = df_dedup.select("_id").distinct().count()
        filas_por_id = df_por_id.count()

        # Los dos pasos de deduplicacion se informan por separado porque
        # significan cosas distintas: duplicados exactos dentro de un mismo
        # lote (reproceso de NiFi) contra capturas viejas del mismo _id en
        # lotes anteriores (evolucion del documento en Mongo).
        log("_id distintos   : %s" % ids_origen)
        log("Duplicados exactos en el lote : %s" % (filas_origen - filas_dedup))
        log("Capturas historicas descartadas: %s" % (filas_dedup - filas_por_id))

        if filas_por_id != ids_origen:
            raise RuntimeError(
                "Seleccion por _id no cerro: %s ids contra %s filas"
                % (ids_origen, filas_por_id)
            )

        df_final = agregar_derivadas(df_por_id, load_process_id).cache()
        cacheados.append(df_final)

        validar_contrato(esquema_de(df_final), "DATAFRAME")

        filas_salida = df_final.count()
        escribir(spark, df_final)
        r = validar_resultado(spark, filas_salida, load_process_id)

        log("=" * 60)
        log("CARGA SILVER OK")
        log("Filas en Silver : %s" % r["filas"])
        # Observaciones técnicas descriptivas. No se interpretan como
        # claves funcionales confirmadas.
        log("Viajes distintos: %s" % r["viajes"])
        log("Escenarios      : %s" % r["escenarios"])
        log("=" * 60)
        return 0

    except Exception as exc:
        log("ERROR en la carga ColDispatchs STG -> CLEANSED")
        log("%s" % exc)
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