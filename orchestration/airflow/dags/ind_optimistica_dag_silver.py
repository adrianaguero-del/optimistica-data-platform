"""
OPTIMISTICA - AIRFLOW - DAG SILVER

Orquesta las capas Landing -> STG -> Silver para Optimization Queue y
Dispatch. Mongo -> Landing permanece en NiFi y el DAG Gold existente no se
modifica.

Entrada de ejecucion (formulario Params o dag_run.conf)
    {
      "business_date": "2026-08-17",
      "queue_status": "WITH_DATA" | "NO_DATA",
      "dispatch_status": "WITH_DATA" | "NO_DATA",
      "correlation_id": "opcional"
    }

Semantica por rama
    WITH_DATA  ejecuta LND -> STG -> Silver.
    NO_DATA    no ejecuta jobs y no modifica STG ni Silver.

Semantica Gold
    Si al menos una rama tiene datos, inicia el job Airflow Gold existente
    mediante CDE Jobs API. Silver termina cuando CDE acepta el pedido y no
    espera el resultado de Gold. Si ambas ramas son NO_DATA, finaliza
    correctamente sin Gold.

Concurrencia
    max_active_runs=1 impide solapamientos entre corridas Silver. Como Gold es
    un Job Run CDE independiente, sigue vigente la regla operativa de no
    iniciar otra Silver mientras la Gold anterior continúe activa.

Compatibilidad
    El formulario Airflow propone D-1 y ambas ramas NO_DATA como valores
    seguros para una prueba manual. dag_run.conf conserva precedencia para
    que NiFi pueda enviar los valores reales en la integracion final.

    CdeHook usa la conexion cde_runtime_api y no requiere URLs ni tokens
    embebidos en este archivo.
"""

import hashlib
import logging
import smtplib
from datetime import datetime, timedelta
from email.mime.text import MIMEText

import pendulum
from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule
from cloudera.airflow.providers.hooks.cde import CdeHook
from cloudera.airflow.providers.operators.cde import CdeRunJobOperator


# ---------------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------------

TZ = pendulum.timezone("America/Argentina/Buenos_Aires")

CONEXION_CDE = "cde_runtime_api"
CONEXION_SMTP = "smtp-mail-alertas-bbd"
DESTINATARIO_ALERTAS = "adrian.a.aguero@set.ypf.com"
GOLD_CDE_JOB_NAME = "ind_optimistica_dag_gold"

ESTADO_WITH_DATA = "WITH_DATA"
ESTADO_NO_DATA = "NO_DATA"
ESTADOS_VALIDOS = {ESTADO_WITH_DATA, ESTADO_NO_DATA}

# Valor inicial para el formulario manual. Se calcula al parsear el DAG, pero
# validar_config lo fija en el XCom de cada run; los retries no lo recalculan.
DEFAULT_BUSINESS_DATE = pendulum.now(TZ).subtract(days=1).to_date_string()

# NiFi/Silver historicamente usan 14 digitos. No se cambia ese contrato en la
# migracion de orquestacion. Un retry del mismo DAG run conserva el valor.
LOAD_PROCESS_ID = (
    "{{ logical_date.in_timezone('America/Argentina/Buenos_Aires')"
    ".format('YYYYMMDDHHmmss') }}"
)

# Los consumidores usan la salida ya validada y normalizada. Asi una entrada
# como " 2026-08-17 " no llega con espacios a Spark y un correlation_id vacio
# aplica siempre el mismo fallback.
VALIDATED_CONF = "ti.xcom_pull(task_ids='validar_config', key='return_value')"
BUSINESS_DATE = "{{ %s['business_date'] }}" % VALIDATED_CONF

LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# ALERTA POR MAIL
# ---------------------------------------------------------------------------

def send_failure_email(context):
    conn = BaseHook.get_connection(CONEXION_SMTP)

    task_instance = context["task_instance"]
    dag_id = task_instance.dag_id
    task_id = task_instance.task_id
    log_url = task_instance.log_url
    exception = context.get("exception")

    subject = "[ERROR] %s - %s" % (dag_id, task_id)
    body = """
    Fallo el proceso %s.

    DAG:  %s
    TASK: %s

    ERROR:
    %s

    Log:
    %s
    """ % (dag_id, dag_id, task_id, exception, log_url)

    msg = MIMEText(body)
    msg["Subject"] = subject
    msg["From"] = conn.login
    msg["To"] = DESTINATARIO_ALERTAS

    with smtplib.SMTP(conn.host, conn.port) as smtp:
        smtp.starttls()
        smtp.login(conn.login, conn.password)
        smtp.send_message(msg)


# ---------------------------------------------------------------------------
# VALIDACION Y BRANCHING
# ---------------------------------------------------------------------------

def _obtener_conf(context):
    dag_run = context.get("dag_run")
    if dag_run is None:
        raise ValueError(
            "El DAG debe ejecutarse como un DagRun de Airflow."
        )

    params = context.get("params") or {}
    if not hasattr(params, "get"):
        raise ValueError("params debe ser un objeto JSON.")

    run_conf = dag_run.conf or {}
    if not hasattr(run_conf, "get"):
        raise ValueError("dag_run.conf debe ser un objeto JSON.")

    # Params habilita el formulario de Airflow. dag_run.conf lo sobreescribe
    # cuando el disparo viene de CDE CLI/API o, mas adelante, desde NiFi.
    conf = dict(params)
    conf.update(run_conf)
    return conf


def _normalizar_estado(conf, clave):
    valor = conf.get(clave)
    if not isinstance(valor, str) or not valor.strip():
        raise ValueError("Falta %s en dag_run.conf." % clave)

    estado = valor.strip().upper()
    if estado not in ESTADOS_VALIDOS:
        raise ValueError(
            "%s invalido: %r. Valores permitidos: %s"
            % (clave, valor, sorted(ESTADOS_VALIDOS))
        )
    return estado


def validar_entrada(**context):
    """Falla antes de CDE si el contrato NiFi/manual es incompleto."""
    conf = _obtener_conf(context)

    business_date = conf.get("business_date")
    if not isinstance(business_date, str):
        raise ValueError(
            "business_date es obligatorio y debe usar formato YYYY-MM-DD."
        )

    business_date = business_date.strip()
    try:
        fecha = datetime.strptime(business_date, "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError(
            "business_date invalida: %r. Formato esperado: YYYY-MM-DD."
            % business_date
        ) from exc

    if fecha.strftime("%Y-%m-%d") != business_date:
        raise ValueError(
            "business_date invalida: %r. Debe usar exactamente YYYY-MM-DD."
            % business_date
        )

    queue_status = _normalizar_estado(conf, "queue_status")
    dispatch_status = _normalizar_estado(conf, "dispatch_status")
    correlation_id = conf.get("correlation_id")
    if correlation_id is None or (
        isinstance(correlation_id, str) and not correlation_id.strip()
    ):
        correlation_id = context.get("run_id")
    elif not isinstance(correlation_id, str):
        raise ValueError("correlation_id debe ser texto cuando se informa.")
    else:
        correlation_id = correlation_id.strip()

    LOGGER.info("business_date=%s", business_date)
    LOGGER.info("queue_status=%s", queue_status)
    LOGGER.info("dispatch_status=%s", dispatch_status)
    LOGGER.info("correlation_id=%s", correlation_id)

    return {
        "business_date": business_date,
        "queue_status": queue_status,
        "dispatch_status": dispatch_status,
        "correlation_id": correlation_id,
    }


def seleccionar_rama(fuente, task_with_data, task_no_data, **context):
    """Selecciona exactamente una ruta para Queue o Dispatch."""
    conf = _obtener_conf(context)
    estado = _normalizar_estado(conf, "%s_status" % fuente)
    if estado == ESTADO_WITH_DATA:
        return task_with_data
    return task_no_data


def seleccionar_salida_gold(**context):
    """Ejecuta Gold salvo que ambas fuentes hayan terminado sin novedades."""
    conf = _obtener_conf(context)
    queue_status = _normalizar_estado(conf, "queue_status")
    dispatch_status = _normalizar_estado(conf, "dispatch_status")

    if (
        queue_status == ESTADO_NO_DATA
        and dispatch_status == ESTADO_NO_DATA
    ):
        return "ambas_ramas_sin_datos"
    return "submit_gold_cde"


def construir_gold_request_id(parent_run_id):
    """Genera un requestID estable para no duplicar Gold en el mismo run."""
    origen = "%s|%s|%s" % (
        "ind_optimistica_dag_silver",
        parent_run_id,
        GOLD_CDE_JOB_NAME,
    )
    huella = hashlib.sha256(origen.encode("utf-8")).hexdigest()[:32]
    return "optimistica-gold-%s" % huella


def lanzar_gold_via_cde(**context):
    """Inicia Gold como Job Run CDE independiente y no espera su resultado."""
    request_id = construir_gold_request_id(context["run_id"])

    hook = CdeHook(
        connection_id=CONEXION_CDE,
        num_retries=3,
        api_timeout=60,
    )

    cde_job_run_id = hook.submit_job(
        job_name=GOLD_CDE_JOB_NAME,
        request_id=request_id,
        variables={},
        overrides={},
    )

    LOGGER.info(
        "Gold enviado a CDE. Job=%s, CDE Job Run ID=%s, requestID=%s, "
        "parent_run_id=%s",
        GOLD_CDE_JOB_NAME,
        cde_job_run_id,
        request_id,
        context["run_id"],
    )

    return {
        "cde_job_run_id": cde_job_run_id,
        "target_job_name": GOLD_CDE_JOB_NAME,
        "request_id": request_id,
        "parent_run_id": context["run_id"],
    }


# ---------------------------------------------------------------------------
# DAG Y OPERADORES
# ---------------------------------------------------------------------------

default_args = {
    "owner": "adrian.a.aguero",
    "start_date": pendulum.datetime(2026, 8, 18, tz=TZ),
    "retry_delay": timedelta(minutes=2),
}

dag = DAG(
    dag_id="ind_optimistica_dag_silver",
    description="Orquesta Landing a Silver y dispara Gold sin modificarlo",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    # Este limite cubre solamente Landing -> STG -> Silver y el envio a CDE.
    # Una hora da margen sobre la duracion normal y acota incidentes queued.
    # Gold continua como un Job Run independiente.
    dagrun_timeout=timedelta(hours=1),
    params={
        "business_date": Param(
            DEFAULT_BUSINESS_DATE,
            type="string",
            format="date",
            title="Fecha funcional",
            description="Fecha YYYY-MM-DD asociada al contenido de Landing.",
        ),
        "queue_status": Param(
            ESTADO_NO_DATA,
            type="string",
            enum=[ESTADO_WITH_DATA, ESTADO_NO_DATA],
            title="Estado Landing Queue",
        ),
        "dispatch_status": Param(
            ESTADO_NO_DATA,
            type="string",
            enum=[ESTADO_WITH_DATA, ESTADO_NO_DATA],
            title="Estado Landing Dispatch",
        ),
        "correlation_id": Param(
            "",
            type="string",
            title="ID de correlacion (opcional)",
            description="Vacio usa automaticamente el run_id de Airflow.",
        ),
    },
    tags=["optimistica", "silver"],
)


def job_silver(task_id, job_name, args, retries):
    """CdeRunJobOperator con la configuracion comun de Silver."""
    return CdeRunJobOperator(
        task_id=task_id,
        job_name=job_name,
        connection_id=CONEXION_CDE,
        overrides={"spark": {"args": args}},
        retries=retries,
        on_failure_callback=send_failure_email,
        dag=dag,
    )


validar_config = PythonOperator(
    task_id="validar_config",
    python_callable=validar_entrada,
    retries=0,
    on_failure_callback=send_failure_email,
    dag=dag,
)

decidir_queue = BranchPythonOperator(
    task_id="decidir_queue",
    python_callable=seleccionar_rama,
    op_kwargs={
        "fuente": "queue",
        "task_with_data": "queue_lnd_to_stg",
        "task_no_data": "queue_no_data",
    },
    retries=0,
    on_failure_callback=send_failure_email,
    dag=dag,
)

decidir_dispatch = BranchPythonOperator(
    task_id="decidir_dispatch",
    python_callable=seleccionar_rama,
    op_kwargs={
        "fuente": "dispatch",
        "task_with_data": "dispatch_lnd_to_stg",
        "task_no_data": "dispatch_no_data",
    },
    retries=0,
    on_failure_callback=send_failure_email,
    dag=dag,
)

# LND -> STG no tiene retry automatico: al final valida y trunca Landing.
queue_lnd_to_stg = job_silver(
    "queue_lnd_to_stg",
    "ind_opt_lnd_to_stg",
    [BUSINESS_DATE],
    retries=0,
)

queue_stg_to_silver = job_silver(
    "queue_stg_to_silver",
    "ind_opt_stg_to_cle",
    [LOAD_PROCESS_ID],
    retries=1,
)

dispatch_lnd_to_stg = job_silver(
    "dispatch_lnd_to_stg",
    "ind_disp_lnd_to_stg",
    [BUSINESS_DATE],
    retries=0,
)

dispatch_stg_to_silver = job_silver(
    "dispatch_stg_to_silver",
    "ind_disp_stg_to_cle",
    [LOAD_PROCESS_ID],
    retries=1,
)

queue_no_data = EmptyOperator(task_id="queue_no_data", dag=dag)
dispatch_no_data = EmptyOperator(task_id="dispatch_no_data", dag=dag)

queue_done = EmptyOperator(
    task_id="queue_done",
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag,
)

dispatch_done = EmptyOperator(
    task_id="dispatch_done",
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag,
)

decidir_gold = BranchPythonOperator(
    task_id="decidir_gold",
    python_callable=seleccionar_salida_gold,
    retries=0,
    on_failure_callback=send_failure_email,
    dag=dag,
)

submit_gold_cde = PythonOperator(
    task_id="submit_gold_cde",
    python_callable=lanzar_gold_via_cde,
    retries=0,
    on_failure_callback=send_failure_email,
    dag=dag,
)

ambas_ramas_sin_datos = EmptyOperator(
    task_id="ambas_ramas_sin_datos",
    dag=dag,
)

fin = EmptyOperator(
    task_id="fin",
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag,
)


# ---------------------------------------------------------------------------
# DEPENDENCIAS
# ---------------------------------------------------------------------------

validar_config >> [decidir_queue, decidir_dispatch]

decidir_queue >> [queue_lnd_to_stg, queue_no_data]
queue_lnd_to_stg >> queue_stg_to_silver >> queue_done
queue_no_data >> queue_done

decidir_dispatch >> [dispatch_lnd_to_stg, dispatch_no_data]
dispatch_lnd_to_stg >> dispatch_stg_to_silver >> dispatch_done
dispatch_no_data >> dispatch_done

[queue_done, dispatch_done] >> decidir_gold
decidir_gold >> [submit_gold_cde, ambas_ramas_sin_datos]
[submit_gold_cde, ambas_ramas_sin_datos] >> fin
