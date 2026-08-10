# Análisis técnico — `optimistica.ind_dim_scenario_optimistica`

## Decisión

Se conserva la dimensión Scenario compartida del modelo original.

```text
scenario_id = clave sustituta Gold
scenario_cd = scenario_id/scenarioid natural de los orígenes
```

`scenario_code` de Optimization Queue no se usa porque en DEV tiene un único valor (`1`).

## Fuentes y resultado esperado

```text
Optimization Queue   701 escenarios
Dispatch               2 escenarios
Dispatch sin match      2: 45788 y 45807
Catálogo compartido   703 escenarios
Más desconocido         1
Total Gold esperado   704 filas
```

Optimization Queue tiene prioridad para completar atributos.

Los escenarios exclusivos de Dispatch se crean así:

```text
scenario_cd                         código conocido
scenario_name_desc                  N/A
scenario_context_desc               N/A
scenario_description_desc           N/A
scenario_horizon_planning_dttm       NULL
```

Si luego aparecen en Queue, el SCD1 completa sus atributos manteniendo la misma clave sustituta.

## Contrato

| Columna | Tipo |
|---|---|
| `scenario_id` | `INT` |
| `scenario_cd` | `INT` |
| `scenario_name_desc` | `STRING` |
| `scenario_context_desc` | `STRING` |
| `scenario_description_desc` | `STRING` |
| `scenario_horizon_planning_dttm` | `TIMESTAMP` |
| `load_process_id` | `BIGINT` |

Miembro desconocido:

```text
-1 | -1 | N/A | N/A | N/A | NULL
```

## Comportamiento

SCD Tipo 1 selectivo:

```text
escenario nuevo       INSERT
atributo modificado   UPDATE
sin cambios           no escribir
```

El job:

- une ambas colecciones;
- detecta atributos contradictorios en Queue;
- asigna IDs solo a escenarios nuevos;
- conserva `load_process_id` sin cambios;
- refresca la tabla después de escribir;
- valida unicidad y cobertura.

## Riesgo conocido

`scenario_horizonplanningdate` coincide con `dwdate` en DEV. Se conserva porque está en el modelo original, pero debe confirmarse funcionalmente en TEST.

## Pendientes para TEST

- Confirmar que `scenario_id` y `scenarioid` representan la misma entidad.
- Buscar más escenarios exclusivos de Dispatch.
- Revisar atributos contradictorios por escenario.
- Confirmar el significado de `scenario_horizonplanningdate`.
- Confirmar si `scenario_code` sigue siendo constante.
- Revisar códigos nulos, negativos o fuera de rango.
- Validar que filas `N/A` se completen cuando aparezcan en Queue.

## Validación DEV

```sql
SELECT
    COUNT(*) AS filas,
    COUNT(DISTINCT scenario_id) AS ids,
    COUNT(DISTINCT scenario_cd) AS codigos
FROM optimistica.ind_dim_scenario_optimistica;
```

Esperado:

```text
704 | 704 | 704
```

```sql
SELECT *
FROM optimistica.ind_dim_scenario_optimistica
WHERE scenario_cd IN (45788, 45807);
```

Deben existir ambas filas con atributos `N/A`.


## Correcciones posteriores a revisión

Se corrigieron dos riesgos bloqueantes:

1. El contrato del destino admite `timestamp` y `timestamp_ntz` para
   `scenario_horizon_planning_dttm`.
2. Un escenario con horizontes `NULL` y no `NULL` ahora se considera conflicto;
   el job ya no selecciona silenciosamente el valor máximo.

También se agregó:

- `scenario_name` nulo o vacío provoca `FAIL`;
- faltantes de `scenario_context` y `scenario_description` se registran antes
  de normalizarlos como `N/A`;
- liberación segura del caché de Queue si falla la lectura de Dispatch.

La dimensión compartida sigue siendo una **inferencia de diseño**: en DEV no hay
solapamiento entre los 701 escenarios de Queue y los 2 de Dispatch. Debe
confirmarse en TEST.

Antes de publicar el hecho y las vistas de consumo debe revisarse el cambio
semántico del nombre `scenario_id`: en Gold es clave sustituta, mientras que
en el origen representa el identificador natural.
