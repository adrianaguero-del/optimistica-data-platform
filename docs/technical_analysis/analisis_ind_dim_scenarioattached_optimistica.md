# Análisis técnico — `optimistica.ind_dim_scenarioattached_optimistica`

**Versión:** 4.0 final  
**Estado:** contrato consolidado; pendiente de ejecución en DEV.

## 1. Contrato

```text
Grano          una fila por TRIM(scenarioattached_name)
Clave natural  scenarioattached_name_desc
Tipo           SCD Tipo 1 selectivo
Dependencia    ind_dim_scenario_optimistica
```

Columnas:

```text
scenarioattached_id           INT
scenarioattached_name_desc    STRING
scenario_id                   INT
scenarioattached_status_desc  STRING
published_ind                 BOOLEAN
publishdate_dttm              TIMESTAMP
comments_desc                 STRING
load_process_id               BIGINT
```

## 2. Estado de workflow vs. estado del solver

[CONFIRMADO] Los dominios son distintos:

```text
ScenarioAttached workflow:
Completed / Inprogress / NEW

Solver:
Feasible / Pending / UserInterrupted
```

Por eso:

```text
scenarioattached_status_desc  se conserva como texto
status_id                     no se incorpora
```

La Fact Optimization Queue mantiene su `status_id` porque allí sí corresponde
al resultado del solver.

## 3. Resolución de Scenario

```text
scenario_cd nulo                -> scenario_id = -1
scenario_cd con match           -> scenario_id real
scenario_cd informado sin match -> FAIL
```

La dimensión Scenario debe existir y contener exactamente:

```text
scenario_id = -1
scenario_cd = -1
```

Además, el job exige IDs y códigos únicos, no nulos y positivos para los
miembros reales.

## 4. Miembro desconocido

```text
scenarioattached_id           -1
scenarioattached_name_desc    N/A
scenario_id                   -1
scenarioattached_status_desc  N/A
published_ind                 false
publishdate_dttm              NULL
comments_desc                 NULL
```

Se inserta por append únicamente si falta y no participa del MERGE.

## 5. Reglas de calidad

Antes de escribir:

- nombre, estado y published son obligatorios;
- `N/A` está reservado para el miembro desconocido;
- comment y publishdate conservan NULL;
- un nombre no puede asociarse a varios escenarios;
- mezcla NULL/no NULL por nombre es conflicto;
- Dim Scenario debe cumplir su contrato;
- el destino debe respetar columnas, orden y tipos.

Después del MERGE:

- exactamente un miembro `-1`;
- todos los nombres de Silver presentes;
- atributos SCD1 iguales a Silver;
- ningún `scenario_id` huérfano;
- ningún ID inválido;
- ningún `load_process_id` nulo o no positivo.

## 6. Comportamiento SCD1

```text
nombre nuevo       INSERT con MAX(id positivo) + ROW_NUMBER()
atributo cambiado  UPDATE conservando scenarioattached_id
sin cambios        no se escribe
```

Atributos actualizables:

```text
scenario_id
scenarioattached_status_desc
published_ind
publishdate_dttm
comments_desc
load_process_id
```

## 7. Evidencia DEV

```text
Filas Silver             28.825
Nombres distintos           701
Nombres en varios scenario    0
Status nulos                  0
Published nulos               0
Comments nulos            1.369
Publishdate nulos          1.656
```

Primera carga esperada:

```text
701 miembros reales
1 miembro desconocido
702 filas finales
```

## 8. Orden de ejecución

```text
1. ind_dim_scenario_optimistica
2. ind_dim_scenarioattached_optimistica
3. ind_ft_optimization_queue_optimistica
```

Job CDE:

```text
ind_opt_dim_scenarioattached
```

Archivo:

```text
gold/dimensions/dim_scenarioattached.py
```

Argumento obligatorio:

```text
<load_process_id>
```

No ejecutar dos instancias en paralelo: la asignación
`MAX(id) + ROW_NUMBER()` requiere un solo escritor.

## 9. Validación SQL

```sql
SELECT
    COUNT(*) AS filas,
    COUNT(DISTINCT scenarioattached_id) AS ids,
    COUNT(DISTINCT scenarioattached_name_desc) AS nombres,
    SUM(
        CASE
            WHEN scenarioattached_id = -1
             AND scenarioattached_name_desc = 'N/A'
             AND scenario_id = -1
             AND scenarioattached_status_desc = 'N/A'
             AND published_ind = false
             AND publishdate_dttm IS NULL
             AND comments_desc IS NULL
            THEN 1 ELSE 0
        END
    ) AS miembro_desconocido,
    MIN(load_process_id) AS min_load,
    MAX(load_process_id) AS max_load
FROM optimistica.ind_dim_scenarioattached_optimistica;
```

Esperado en la primera carga DEV:

```text
filas                 702
ids                   702
nombres               702
miembro_desconocido     1
```

## 10. Mejoras aplicadas sobre la versión de Claudia

Se conserva su contrato funcional y se agregan:

- detección de columnas duplicadas al normalizar;
- validación explícita de tipos de Dim Scenario;
- miembro Scenario exactamente `-1 / -1`;
- unicidad de `scenario_cd`;
- colisión de `N/A` tanto en nombre como en estado;
- validación completa del miembro desconocido;
- validación de `load_process_id > 0`;
- aclaración de concurrencia de escritor único.
