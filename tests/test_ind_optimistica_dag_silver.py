"""Pruebas estructurales del DAG Silver sin requerir Airflow instalado."""

import importlib.util
import sys
import types
import unittest
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
DAG_PATH = (
    REPO_ROOT
    / "orchestration"
    / "airflow"
    / "dags"
    / "ind_optimistica_dag_silver.py"
)


class FakeDAG:
    def __init__(self, **kwargs):
        self.task_dict = {}
        for key, value in kwargs.items():
            setattr(self, key, value)

    def add_task(self, task):
        self.task_dict[task.task_id] = task

    def get_task(self, task_id):
        return self.task_dict[task_id]


def _as_list(value):
    return value if isinstance(value, (list, tuple)) else [value]


def _link(left, right):
    for upstream in _as_list(left):
        for downstream in _as_list(right):
            upstream.downstream_task_ids.add(downstream.task_id)
            downstream.upstream_task_ids.add(upstream.task_id)


class FakeOperator:
    def __init__(self, task_id, dag=None, **kwargs):
        self.task_id = task_id
        self.dag = dag
        self.upstream_task_ids = set()
        self.downstream_task_ids = set()
        for key, value in kwargs.items():
            setattr(self, key, value)
        if dag is not None:
            dag.add_task(self)

    def __rshift__(self, other):
        _link(self, other)
        return other

    def __rrshift__(self, other):
        _link(other, self)
        return self


class FakeBaseHook:
    @staticmethod
    def get_connection(_connection_id):
        raise AssertionError("Las pruebas no deben enviar correo.")


class FakeCdeHook:
    instances = []

    def __init__(self, **kwargs):
        self.init_kwargs = kwargs
        self.submit_calls = []
        self.__class__.instances.append(self)

    def submit_job(self, **kwargs):
        self.submit_calls.append(kwargs)
        return 9845


class FakeTriggerRule:
    NONE_FAILED_MIN_ONE_SUCCESS = "none_failed_min_one_success"


class FakeParam:
    def __init__(self, default=None, **kwargs):
        self.default = default
        for key, value in kwargs.items():
            setattr(self, key, value)


class FakePendulumNow:
    def subtract(self, **_kwargs):
        return self

    @staticmethod
    def to_date_string():
        return "2026-08-18"


def _module(name, **attributes):
    module = types.ModuleType(name)
    for key, value in attributes.items():
        setattr(module, key, value)
    sys.modules[name] = module
    return module


def _install_stubs():
    pendulum = _module("pendulum")
    pendulum.timezone = lambda name: name
    pendulum.datetime = lambda *args, **kwargs: (args, kwargs)
    pendulum.now = lambda _timezone: FakePendulumNow()

    _module("airflow", DAG=FakeDAG)
    _module("airflow.hooks")
    _module("airflow.hooks.base", BaseHook=FakeBaseHook)
    _module("airflow.models")
    _module("airflow.models.param", Param=FakeParam)
    _module("airflow.operators")
    _module("airflow.operators.empty", EmptyOperator=FakeOperator)
    _module(
        "airflow.operators.python",
        BranchPythonOperator=FakeOperator,
        PythonOperator=FakeOperator,
    )
    _module("airflow.utils")
    _module("airflow.utils.trigger_rule", TriggerRule=FakeTriggerRule)

    _module("cloudera")
    _module("cloudera.airflow")
    _module("cloudera.airflow.providers")
    _module("cloudera.airflow.providers.hooks")
    _module(
        "cloudera.airflow.providers.hooks.cde",
        CdeHook=FakeCdeHook,
    )
    _module("cloudera.airflow.providers.operators")
    _module(
        "cloudera.airflow.providers.operators.cde",
        CdeRunJobOperator=FakeOperator,
    )


def _load_dag_module():
    _install_stubs()
    spec = importlib.util.spec_from_file_location(
        "ind_optimistica_dag_silver_under_test",
        DAG_PATH,
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeDagRun:
    def __init__(self, conf):
        self.conf = conf


class SilverDagTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = _load_dag_module()
        cls.dag = cls.module.dag

    @staticmethod
    def context(queue_status="WITH_DATA", dispatch_status="WITH_DATA"):
        return {
            "dag_run": FakeDagRun(
                {
                    "business_date": "2026-08-17",
                    "queue_status": queue_status,
                    "dispatch_status": dispatch_status,
                }
            ),
            "run_id": "manual__test",
        }

    def test_four_status_combinations(self):
        cases = [
            ("WITH_DATA", "WITH_DATA", "queue_lnd_to_stg", "dispatch_lnd_to_stg", "submit_gold_cde"),
            ("WITH_DATA", "NO_DATA", "queue_lnd_to_stg", "dispatch_no_data", "submit_gold_cde"),
            ("NO_DATA", "WITH_DATA", "queue_no_data", "dispatch_lnd_to_stg", "submit_gold_cde"),
            ("NO_DATA", "NO_DATA", "queue_no_data", "dispatch_no_data", "ambas_ramas_sin_datos"),
        ]

        for queue_status, dispatch_status, queue_task, dispatch_task, gold_task in cases:
            with self.subTest(queue=queue_status, dispatch=dispatch_status):
                context = self.context(queue_status, dispatch_status)
                self.assertEqual(
                    self.module.seleccionar_rama(
                        "queue",
                        "queue_lnd_to_stg",
                        "queue_no_data",
                        **context,
                    ),
                    queue_task,
                )
                self.assertEqual(
                    self.module.seleccionar_rama(
                        "dispatch",
                        "dispatch_lnd_to_stg",
                        "dispatch_no_data",
                        **context,
                    ),
                    dispatch_task,
                )
                self.assertEqual(
                    self.module.seleccionar_salida_gold(**context),
                    gold_task,
                )

    def test_input_validation(self):
        context = self.context("with_data", " no_data ")
        context["dag_run"].conf["business_date"] = " 2026-08-17 "
        context["dag_run"].conf["correlation_id"] = " "
        result = self.module.validar_entrada(**context)
        self.assertEqual(result["business_date"], "2026-08-17")
        self.assertEqual(result["queue_status"], "WITH_DATA")
        self.assertEqual(result["dispatch_status"], "NO_DATA")
        self.assertEqual(result["correlation_id"], "manual__test")

        invalid_configs = [
            {},
            {"business_date": "2026-08-17", "queue_status": "ERROR", "dispatch_status": "NO_DATA"},
            {"business_date": "2026-8-17", "queue_status": "WITH_DATA", "dispatch_status": "NO_DATA"},
            {"business_date": "2026-02-30", "queue_status": "WITH_DATA", "dispatch_status": "NO_DATA"},
            {"business_date": "2026-08-17", "queue_status": "WITH_DATA", "dispatch_status": "NO_DATA", "correlation_id": 17},
        ]
        for conf in invalid_configs:
            with self.subTest(conf=conf):
                with self.assertRaises(ValueError):
                    self.module.validar_entrada(
                        dag_run=FakeDagRun(conf),
                        run_id="manual__invalid",
                    )

    def test_airflow_ui_params_are_safe_defaults(self):
        params = self.dag.params
        self.assertEqual(params["business_date"].default, self.module.DEFAULT_BUSINESS_DATE)
        self.assertEqual(params["queue_status"].default, "NO_DATA")
        self.assertEqual(params["dispatch_status"].default, "NO_DATA")
        self.assertEqual(params["correlation_id"].default, "")
        self.assertEqual(
            params["queue_status"].enum,
            ["WITH_DATA", "NO_DATA"],
        )

        # dag_run.conf conserva precedencia sobre los valores del formulario.
        context = self.context("WITH_DATA", "NO_DATA")
        context["params"] = {
            "business_date": "2026-08-18",
            "queue_status": "NO_DATA",
            "dispatch_status": "NO_DATA",
            "correlation_id": "from-ui",
        }
        result = self.module.validar_entrada(**context)
        self.assertEqual(result["business_date"], "2026-08-17")
        self.assertEqual(result["queue_status"], "WITH_DATA")

    def test_graph(self):
        expected_task_ids = {
            "validar_config",
            "decidir_queue",
            "decidir_dispatch",
            "queue_lnd_to_stg",
            "queue_stg_to_silver",
            "dispatch_lnd_to_stg",
            "dispatch_stg_to_silver",
            "queue_no_data",
            "dispatch_no_data",
            "queue_done",
            "dispatch_done",
            "decidir_gold",
            "submit_gold_cde",
            "ambas_ramas_sin_datos",
            "fin",
        }
        self.assertEqual(set(self.dag.task_dict), expected_task_ids)

        expected_downstream = {
            "validar_config": {"decidir_queue", "decidir_dispatch"},
            "decidir_queue": {"queue_lnd_to_stg", "queue_no_data"},
            "queue_lnd_to_stg": {"queue_stg_to_silver"},
            "queue_stg_to_silver": {"queue_done"},
            "queue_no_data": {"queue_done"},
            "decidir_dispatch": {"dispatch_lnd_to_stg", "dispatch_no_data"},
            "dispatch_lnd_to_stg": {"dispatch_stg_to_silver"},
            "dispatch_stg_to_silver": {"dispatch_done"},
            "dispatch_no_data": {"dispatch_done"},
            "queue_done": {"decidir_gold"},
            "dispatch_done": {"decidir_gold"},
            "decidir_gold": {"submit_gold_cde", "ambas_ramas_sin_datos"},
            "submit_gold_cde": {"fin"},
            "ambas_ramas_sin_datos": {"fin"},
            "fin": set(),
        }
        for task_id, downstream in expected_downstream.items():
            self.assertEqual(
                self.dag.get_task(task_id).downstream_task_ids,
                downstream,
                task_id,
            )

        for join_task in ("queue_done", "dispatch_done", "fin"):
            self.assertEqual(
                self.dag.get_task(join_task).trigger_rule,
                "none_failed_min_one_success",
            )

    def test_cde_job_contracts(self):
        expected = {
            "queue_lnd_to_stg": ("ind_opt_lnd_to_stg", [self.module.BUSINESS_DATE], 0),
            "queue_stg_to_silver": ("ind_opt_stg_to_cle", [self.module.LOAD_PROCESS_ID], 1),
            "dispatch_lnd_to_stg": ("ind_disp_lnd_to_stg", [self.module.BUSINESS_DATE], 0),
            "dispatch_stg_to_silver": ("ind_disp_stg_to_cle", [self.module.LOAD_PROCESS_ID], 1),
        }
        for task_id, (job_name, args, retries) in expected.items():
            with self.subTest(task_id=task_id):
                task = self.dag.get_task(task_id)
                self.assertEqual(task.job_name, job_name)
                self.assertEqual(task.connection_id, "cde_runtime_api")
                self.assertEqual(task.overrides, {"spark": {"args": args}})
                self.assertEqual(task.retries, retries)

    def test_dag_and_gold_submission_safety(self):
        self.assertEqual(self.dag.dag_id, "ind_optimistica_dag_silver")
        self.assertIsNone(self.dag.schedule_interval)
        self.assertFalse(self.dag.catchup)
        self.assertEqual(self.dag.max_active_runs, 1)
        self.assertEqual(self.dag.max_active_tasks, 2)
        self.assertEqual(self.dag.dagrun_timeout.total_seconds(), 3600)

        submit = self.dag.get_task("submit_gold_cde")
        self.assertEqual(submit.python_callable, self.module.lanzar_gold_via_cde)
        self.assertEqual(submit.retries, 0)

        FakeCdeHook.instances.clear()
        result = self.module.lanzar_gold_via_cde(run_id="manual__silver-test")
        hook = FakeCdeHook.instances[-1]
        self.assertEqual(
            hook.init_kwargs,
            {
                "connection_id": "cde_runtime_api",
                "num_retries": 3,
                "api_timeout": 60,
            },
        )
        self.assertEqual(len(hook.submit_calls), 1)
        call = hook.submit_calls[0]
        self.assertEqual(call["job_name"], "ind_optimistica_dag_gold")
        self.assertEqual(call["variables"], {})
        self.assertEqual(call["overrides"], {})
        self.assertEqual(result["cde_job_run_id"], 9845)
        self.assertEqual(result["request_id"], call["request_id"])
        self.assertEqual(
            call["request_id"],
            self.module.construir_gold_request_id("manual__silver-test"),
        )
        self.assertNotEqual(
            call["request_id"],
            self.module.construir_gold_request_id("manual__otro-run"),
        )


if __name__ == "__main__":
    unittest.main()
