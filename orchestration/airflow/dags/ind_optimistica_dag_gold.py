"""
OPTIMISTICA - AIRFLOW - DAG GOLD

Orquesta los 12 jobs CDE de la capa Gold.

load_process_id
    Se genera UNA sola vez por DAG run a partir de logical_date, con formato
    YYYYMMDDHHmm (12 digitos, numerico y positivo).

    El mismo valor se envia como argumento a los 12 jobs CDE.

    Las facts realizan overwrite completo, por lo que quedan identificadas
    con el load_process_id de la corrida actual.

    Las dimensiones realizan escrituras selectivas. Las filas que no sufren
    cambios conservan el load_process_id de la corrida que las inserto o
    actualizo por ultima vez.

    Un reintento del mismo DAG run reutiliza el mismo valor.

    Verificado 2026-08-06: el argumento llega correctamente al job CDE.

Disparo
    schedule_interval=None: por ahora el DAG se dispara manualmente desde
    Airflow UI.
    La senal automatica desde NiFi al terminar Silver queda pendiente.

Escritor unico
    max_active_runs=1 evita dos ejecuciones simultaneas de ESTE DAG, pero no
    impide que alguien dispare a mano un job Gold desde CDE mientras el DAG
    corre. Los jobs no deben ejecutarse manualmente en paralelo con el DAG:
    las dimensiones asignan claves con MAX(id) + ROW_NUMBER() y no admiten
    dos escritores sobre la misma tabla.

Idempotencia
    Las dimensiones usan MERGE selectivo: una reejecucion sin cambios no
    escribe. Las facts hacen overwrite completo. Por eso retries=1 es seguro
    en todas las tareas.

Dependencias
    nivel 1  9 dimensiones sin dependencias entre si (paralelo)
    nivel 2  scenarioattached, que resuelve una FK contra dim_scenario
    nivel 3  las dos facts, cada una detras de sus dimensiones

    ind_dim_scenario alimenta las dos patas: la lee scenarioattached (Queue)
    y tambien la fact Dispatch. Es el punto de acoplamiento entre ambas
    colecciones.
"""

import smtplib
from datetime import timedelta
from email.mime.text import MIMEText

import pendulum
from airflow import DAG
from airflow.hooks.base import BaseHook
from cloudera.airflow.providers.operators.cde import CdeRunJobOperator


# ---------------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------------

TZ = pendulum.timezone("America/Argentina/Buenos_Aires")

CONEXION_CDE = "cde_runtime_api"
CONEXION_SMTP = "smtp-mail-alertas-bbd"

# TODO: reemplazar por la casilla que corresponda antes de productivizar.
DESTINATARIO_ALERTAS = "adrian.a.aguero@set.ypf.com"

# Un unico load_process_id para las 12 tablas de la corrida.
LOAD_PROCESS_ID = "{{ logical_date.in_timezone('America/Argentina/Buenos_Aires').format('YYYYMMDDHHmm') }}"

default_args = {
    "owner": "adrian.a.aguero",
    "start_date": pendulum.datetime(2026, 8, 1, tz=TZ),
    "retry_delay": timedelta(minutes=2),
}


# ---------------------------------------------------------------------------
# ALERTA POR MAIL
# ---------------------------------------------------------------------------

def send_failure_email(context):
    conn = BaseHook.get_connection(CONEXION_SMTP)

    dag_id = context["task_instance"].dag_id
    task_id = context["task_instance"].task_id
    log_url = context["task_instance"].log_url

    subject = "[ERROR] %s - %s" % (dag_id, task_id)
    body = """
    Fallo el proceso ind_optimistica_dag_gold.

    DAG:  %s
    TASK: %s

    Log:
    %s
    """ % (dag_id, task_id, log_url)

    msg = MIMEText(body)
    msg["Subject"] = subject
    msg["From"] = conn.login
    msg["To"] = DESTINATARIO_ALERTAS

    with smtplib.SMTP(conn.host, conn.port) as smtp:
        smtp.starttls()
        smtp.login(conn.login, conn.password)
        smtp.send_message(msg)


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------

dag = DAG(
    dag_id="ind_optimistica_dag_gold",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    # Evita dos ejecuciones simultaneas de este DAG. No protege contra una
    # ejecucion manual de un job Gold desde CDE en paralelo (ver docstring).
    max_active_runs=1,
    max_active_tasks=4,
    # Limita incidentes de infraestructura donde las tareas permanecen en
    # queued sin que el executor llegue a iniciar sus worker pods.
    dagrun_timeout=timedelta(hours=2),
)


def job_gold(task_id, job_name):
    """CdeRunJobOperator con la configuracion comun a los 12 jobs."""
    return CdeRunJobOperator(
        task_id=task_id,
        job_name=job_name,
        connection_id=CONEXION_CDE,
        overrides={"spark": {"args": [LOAD_PROCESS_ID]}},
        retries=1,
        on_failure_callback=send_failure_email,
        dag=dag,
    )


# ---------------------------------------------------------------------------
# NIVEL 1 - DIMENSIONES SIN DEPENDENCIAS
# ---------------------------------------------------------------------------

# Pata Optimization Queue
dim_scope = job_gold("dim_scope", "ind_opt_dim_scope")
dim_host = job_gold("dim_host", "ind_opt_dim_host")
dim_status = job_gold("dim_status", "ind_opt_dim_status")

# Compartida por las dos patas: lee Queue y Dispatch
dim_scenario = job_gold("dim_scenario", "ind_opt_dim_scenario")

# Pata Dispatch
dim_terminal = job_gold("dim_terminal", "ind_opt_dim_terminal")
dim_vehicle = job_gold("dim_vehicle", "ind_opt_dim_vehicle")
dim_product = job_gold("dim_product", "ind_opt_dim_product")
dim_client = job_gold("dim_client", "ind_opt_dim_client")

# En DEV queda solo con el miembro -1, pero DEBE ejecutarse igual:
# la fact valida que la dimension exista y tenga su miembro desconocido,
# y las 35 filas de Dispatch resuelven contra el.
dim_businessunit = job_gold("dim_businessunit", "ind_opt_dim_businessunit")


# ---------------------------------------------------------------------------
# NIVEL 2 - DIMENSION CON FK A OTRA DIMENSION
# ---------------------------------------------------------------------------

dim_scenarioattached = job_gold(
    "dim_scenarioattached",
    "ind_opt_dim_scenarioattached",
)


# ---------------------------------------------------------------------------
# NIVEL 3 - FACTS
# ---------------------------------------------------------------------------

ft_optimization_queue = job_gold(
    "ft_optimization_queue",
    "ind_opt_ft_optimization_queue",
)

ft_dispatch = job_gold("ft_dispatch", "ind_opt_ft_dispatch")


# ---------------------------------------------------------------------------
# DEPENDENCIAS
# ---------------------------------------------------------------------------

# scenarioattached resuelve scenario_id contra dim_scenario
dim_scenario >> dim_scenarioattached

# Fact Queue: scope, host, status, scenario y scenarioattached.
# dim_scenario es transitivamente redundante (scenarioattached ya depende de
# ella), pero se declara igual: la fact resuelve scenario_id contra esa
# dimension y la valida antes de escribir. Mantener la arista explicita deja
# la dependencia real a la vista, la expresa igual que en ft_dispatch y
# sobrevive a un cambio futuro en la cadena de scenarioattached.
[
    dim_scope,
    dim_host,
    dim_status,
    dim_scenario,
    dim_scenarioattached,
] >> ft_optimization_queue

# Fact Dispatch: las cinco dimensiones de Dispatch mas scenario
[
    dim_terminal,
    dim_vehicle,
    dim_product,
    dim_client,
    dim_businessunit,
    dim_scenario,
] >> ft_dispatch
