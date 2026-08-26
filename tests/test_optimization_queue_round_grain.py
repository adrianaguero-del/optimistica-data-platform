"""Controles estructurales del contrato funcional por round.

No sustituyen la prueba Spark/CDE. Evitan que cambios mecánicos reviertan las
decisiones centrales del grano antes de desplegar los jobs.
"""

import ast
import unittest
from pathlib import Path


RAIZ = Path(__file__).resolve().parents[1]
SILVER = RAIZ / "pipelines" / "optimization_queue" / "stg_to_silver.py"
FACT = RAIZ / "gold" / "facts" / "ft_optimization_queue.py"


def cargar_ast(ruta: Path):
    return ast.parse(ruta.read_text(encoding="utf-8"), filename=str(ruta))


def funcion(arbol, nombre):
    return next(
        nodo
        for nodo in arbol.body
        if isinstance(nodo, ast.FunctionDef) and nodo.name == nombre
    )


class TestGranoRoundSilver(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.texto = SILVER.read_text(encoding="utf-8")
        cls.arbol = cargar_ast(SILVER)

    def test_seleccion_particiona_por_round(self):
        codigo = ast.unparse(funcion(self.arbol, "seleccionar_por_round"))
        self.assertIn("Window.partitionBy('round')", codigo)
        self.assertIn("F.col('batch_id').desc_nulls_last()", codigo)
        self.assertIn("F.col('dwdate_ts').desc_nulls_last()", codigo)
        self.assertIn("F.col('_id').desc_nulls_last()", codigo)

    def test_round_es_obligatorio_y_unico_en_salida(self):
        self.assertIn('raise RuntimeError("%s filas sin round"', self.texto)
        self.assertIn('"Silver no quedo con una fila por round', self.texto)

    def test_equivalencia_excluye_solo_campos_tecnicos_acordados(self):
        asignacion = next(
            nodo
            for nodo in self.arbol.body
            if isinstance(nodo, ast.Assign)
            and any(
                isinstance(objetivo, ast.Name)
                and objetivo.id == "COLUMNAS_TECNICAS_ROUND"
                for objetivo in nodo.targets
            )
        )
        self.assertEqual(
            ast.literal_eval(asignacion.value),
            {
                "_id",
                "dwdate",
                "dwentitypk",
                "batch_id",
                "scenario_horizonplanningdate",
            },
        )

    def test_variacion_tecnica_se_mide_antes_de_seleccionar(self):
        codigo_main = ast.unparse(funcion(self.arbol, "main"))
        self.assertIn(
            "informar_variacion_tecnica_por_round(df_dedup)",
            codigo_main,
        )

        codigo_metrica = ast.unparse(
            funcion(self.arbol, "informar_variacion_tecnica_por_round")
        )
        self.assertIn("scenario_horizonplanningdate", codigo_metrica)
        self.assertIn("rounds_horizonte_variable", codigo_metrica)
        self.assertIn("eqNullSafe", codigo_metrica)
        self.assertIn("Silver conservara el valor del representante", codigo_metrica)


class TestGranoRoundFact(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.texto = FACT.read_text(encoding="utf-8")

    def test_fact_valida_round_en_origen_y_destino(self):
        self.assertGreaterEqual(
            self.texto.count('F.countDistinct("round_cd").alias("rounds")'),
            3,
        )
        self.assertIn("Silver no contiene una fila válida por round", self.texto)
        self.assertIn("round_cd no es único en Gold", self.texto)

    def test_id_se_conserva_como_trazabilidad(self):
        self.assertIn(
            "optimization_queue_id`` conserva el ``_id`` representante",
            self.texto,
        )
        self.assertIn(
            '"optimization_queue_id",',
            self.texto,
        )

    def test_fact_conserva_controles_silenciosos_de_alto_impacto(self):
        self.assertIn('alias("_scenario_horizon_raw")', self.texto)
        self.assertIn('alias("horizontes_invalidos")', self.texto)
        self.assertIn("debe contener exactamente un ID -1", self.texto)
        self.assertIn("def validar_contrato_destino", self.texto)
        self.assertIn('(\"load_process_id\", (\"bigint\",))', self.texto)


if __name__ == "__main__":
    unittest.main()
