"""Contrato de regresión de la dimensión ScenarioAttached.

Estos tests fijan las decisiones funcionales y físicas del job actual antes de
refactorizarlo. No sustituyen una corrida Spark/CDE ni la comparación de datos
en DEV.
"""

import ast
import unittest
from pathlib import Path


RAIZ = Path(__file__).resolve().parents[1]
JOB = RAIZ / "gold" / "dimensions" / "dim_scenarioattached.py"


def cargar_ast():
    return ast.parse(JOB.read_text(encoding="utf-8"), filename=str(JOB))


def funcion(arbol, nombre):
    return next(
        nodo
        for nodo in arbol.body
        if isinstance(nodo, ast.FunctionDef) and nodo.name == nombre
    )


def constante(arbol, nombre):
    for nodo in arbol.body:
        if isinstance(nodo, ast.Assign):
            objetivos = nodo.targets
            valor = nodo.value
        elif isinstance(nodo, ast.AnnAssign):
            objetivos = [nodo.target]
            valor = nodo.value
        else:
            continue

        if any(
            isinstance(objetivo, ast.Name) and objetivo.id == nombre
            for objetivo in objetivos
        ):
            return ast.literal_eval(valor)

    raise AssertionError("No se encontró la constante %s" % nombre)


class TestContratoDimScenarioAttached(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.texto = JOB.read_text(encoding="utf-8")
        cls.arbol = cargar_ast()

    def test_tablas_y_grano_funcional(self):
        self.assertEqual(
            constante(self.arbol, "TABLA_ORIGEN"),
            "optimistica.colgappoptimizationqueue",
        )
        self.assertEqual(
            constante(self.arbol, "TABLA_DIM_SCENARIO"),
            "optimistica.ind_dim_scenario_optimistica",
        )
        self.assertEqual(
            constante(self.arbol, "TABLA_DESTINO"),
            "optimistica.ind_dim_scenarioattached_optimistica",
        )

        codigo = ast.unparse(funcion(self.arbol, "construir_catalogo"))
        self.assertIn("groupBy('scenarioattached_name_desc')", codigo)

    def test_contrato_destino_se_mantiene_exacto(self):
        self.assertEqual(
            constante(self.arbol, "CONTRATO_DESTINO"),
            [
                ("scenarioattached_id", ("int",)),
                ("scenarioattached_name_desc", ("string",)),
                ("scenario_id", ("int",)),
                ("scenarioattached_status_desc", ("string",)),
                ("published_ind", ("boolean",)),
                ("publishdate_dttm", ("timestamp", "timestamp_ntz")),
                ("comments_desc", ("string",)),
                ("load_process_id", ("bigint",)),
            ],
        )

    def test_atributos_scd1_no_cambian(self):
        self.assertEqual(
            constante(self.arbol, "ATRIBUTOS_SCD1"),
            [
                "scenario_id",
                "scenarioattached_status_desc",
                "published_ind",
                "publishdate_dttm",
                "comments_desc",
            ],
        )

    def test_miembro_desconocido_es_menos_uno(self):
        self.assertEqual(constante(self.arbol, "DESCONOCIDO_ID"), -1)
        self.assertEqual(constante(self.arbol, "DESCONOCIDO_TEXTO"), "N/A")

        codigo = ast.unparse(funcion(self.arbol, "asegurar_desconocido"))
        self.assertIn("DESCONOCIDO_ID", codigo)
        self.assertIn("DESCONOCIDO_TEXTO", codigo)
        self.assertIn("writeTo(TABLA_DESTINO).append()", codigo)

    def test_conflictos_de_un_mismo_nombre_producen_error(self):
        codigo = ast.unparse(funcion(self.arbol, "construir_catalogo"))
        for control in (
            "escenarios",
            "status_distintos",
            "published_distintos",
            "publicaciones_no_nulas",
            "comments_no_nulos",
        ):
            self.assertIn(control, codigo)
        self.assertIn("presentan conflictos", codigo)

    def test_scenario_nulo_va_a_menos_uno_y_sin_match_falla(self):
        codigo = ast.unparse(funcion(self.arbol, "resolver_scenario_id"))
        self.assertIn("F.when(F.col('scenario_cd').isNull()", codigo)
        self.assertIn("F.lit(DESCONOCIDO_ID)", codigo)
        self.assertIn("informado sin correspondencia", codigo)
        self.assertIn("altero la cardinalidad", codigo)

    def test_ids_nuevos_se_asignan_de_forma_deterministica(self):
        codigo = ast.unparse(funcion(self.arbol, "preparar_merge"))
        self.assertIn("F.max('scenarioattached_id')", codigo)
        self.assertIn(
            "Window.orderBy('scenarioattached_name_desc')",
            codigo,
        )
        self.assertIn("MAX_INT", codigo)

    def test_merge_usa_nombre_y_actualiza_solo_scd1(self):
        codigo = ast.unparse(funcion(self.arbol, "ejecutar_merge"))
        self.assertIn("ON target.scenarioattached_name_desc", codigo)
        self.assertIn("source.scenarioattached_name_desc", codigo)
        for atributo in constante(self.arbol, "ATRIBUTOS_SCD1"):
            self.assertIn("target.%s" % atributo, codigo)

    def test_error_del_job_se_propaga_a_cde(self):
        main = ast.unparse(funcion(self.arbol, "main"))
        self.assertIn("return 1", main)
        self.assertIn("sys.exit(main())", self.texto)


if __name__ == "__main__":
    unittest.main()
