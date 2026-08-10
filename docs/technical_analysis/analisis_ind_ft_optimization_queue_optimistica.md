# Análisis técnico — `optimistica.ind_ft_optimization_queue_optimistica`

## 1. Decisión final

```text
Grano                  una fila por documento MongoDB
PK lógica              optimization_queue_id = Silver._id
Fuente                 optimistica.colgappoptimizationqueue
Modo de escritura      reconstrucción completa
Medida de duración     timespent_qty
```

`round_cd` permanece como atributo y puede repetirse.

```text
COUNT(*)                    cantidad de documentos
COUNT(DISTINCT round_cd)    cantidad de corridas del solver
```

Iceberg no impone una restricción física `PRIMARY KEY`. La unicidad de
`optimization_queue_id` la controla el job.

---

## 2. Decisión sobre la duración

Se conserva únicamente:

```text
timespent_qty <- Silver.timespent_minutes
```

No se incorpora una segunda medida calculada desde `startdate` y `enddate`.

### Evidencia medida en DEV

```text
Filas totales                         28.825
Filas con timespent_minutes            1.177
Cobertura aproximada                    4,1%
```

También se comprobó que, en las 1.177 filas donde existen ambos valores:

```text
timespent_minutes * 60 != duration_seconds
coincidencias exactas                 0
diferencia promedio              310,34 segundos
diferencia máxima               6.968,00 segundos
```

Por lo tanto, no deben mezclarse ni tratarse como medidas equivalentes.

`timespent_qty` representa el tiempo en minutos informado por el solver. Es
nullable porque la fuente no lo informa en la mayoría del histórico disponible.

---

## 3. Impacto sobre las dimensiones

La decisión de mantener el grano por `_id` no modifica:

```text
ind_dim_scenario_optimistica
ind_dim_scenarioattached_optimistica
ind_dim_scope_optimistica
ind_dim_host_optimistica
ind_dim_status_optimistica
```

Se conservan sus granos, claves sustitutas, miembros desconocidos `-1` y
reglas SCD1 o insert-only. No se crea una dimensión Round.

---

## 4. Contrato definitivo

| Columna | Tipo | Fuente/regla |
|---|---|---|
| `optimization_queue_id` | `STRING` | Silver.`_id`; PK lógica |
| `scenario_id` | `INT` | FK: Silver.`scenario_id` = dimensión.`scenario_cd` |
| `scenarioattached_id` | `INT` | FK por `scenarioattached_name` |
| `scope_id` | `INT` | FK por `scope`; `-1` si está ausente |
| `host_id` | `INT` | FK por `host`; `-1` si está ausente |
| `status_id` | `INT` | FK por `status`; resultado del solver |
| `operation_type_cd` | `STRING` | Silver.`operationtype` |
| `round_cd` | `STRING` | Silver.`round`; corrida del solver |
| `checked_ind` | `BOOLEAN` | Silver.`checked` |
| `fecha_inicial_dttm` | `TIMESTAMP` | Silver.`startdate` |
| `fecha_final_dttm` | `TIMESTAMP` | Silver.`enddate` |
| `timespent_qty` | `DECIMAL(18,6)` | minutos informados por el solver |
| `last_optimization_user_cd` | `STRING` | Silver.`lastoptimizationusermongoid` |
| `dw_dttm` | `TIMESTAMP` | Silver.`dwdate` |
| `dw_entity_pk_cd` | `STRING` | Silver.`dwentitypk` |
| `load_process_id` | `BIGINT` | parámetro del job |

La única modificación estructural respecto del contrato heredado es:

```text
load_process_id INT -> BIGINT
```

---

## 5. Resolución de claves foráneas

```text
clave natural nula/vacía             FK = -1
clave natural informada y existente  FK de la dimensión
clave natural informada sin match    FAIL
```

Esto evita claves foráneas nulas.

En DEV se espera especialmente:

```text
scope nulo/vacío   27.408 documentos -> scope_id = -1
host nulo/vacío       216 documentos -> host_id = -1
```

El job vuelve a medir y registrar estas cantidades.

---

## 6. Diferencias respecto del job heredado

El script heredado no es compatible con la Silver actual porque:

```text
usa c.timespent
Silver expone timespent_minutes

reparsea startdate/enddate/dwdate
Silver ya los entrega tipados

omite dw_entity_pk_cd
la tabla destino contiene esa columna

deja FK nulas
el nuevo contrato exige ID válido o -1

castea load_process_id a INT
el nuevo contrato exige BIGINT

no valida unicidad por _id
la nueva implementación falla ante duplicados
```

No se agrega ninguna medida derivada para reemplazar los nulos de
`timespent_qty`.

---

## 7. Escritura

La fact se reconstruye completamente:

```python
fact.writeTo(DESTINO).overwrite(F.lit(True))
```

La condición `TRUE` expresa de forma explícita que deben reemplazarse todas las
filas existentes. No depende del particionado de la tabla y no realiza append
ni merge por `_id`.

---

## 8. Validaciones previas

El job controla:

1. existencia de Silver, dimensiones y fact;
2. columnas requeridas en Silver;
3. contrato exacto de la fact;
4. exactamente un miembro `-1` en cada dimensión;
5. unicidad de IDs y claves naturales de las dimensiones;
6. Silver no vacía;
7. `_id` no nulo, no vacío y único;
8. `round` no nulo ni vacío;
9. ausencia de colisiones con el texto reservado `N/A`;
10. claves informadas sin correspondencia en dimensión;
11. que los joins no multipliquen ni pierdan documentos;
12. que ninguna FK quede nula;
13. cantidad de filas con `timespent_qty` informado.

---

## 9. Validaciones posteriores

```text
COUNT(Gold)                            = COUNT(Silver)
COUNT(DISTINCT optimization_queue_id)  = COUNT(Gold)
IDs de Gold                            = IDs de Silver
ninguna FK                             = NULL
MIN(load_process_id)                   = parámetro actual
MAX(load_process_id)                   = parámetro actual
```

También se informa la cobertura final de `timespent_qty`.

---

## 10. Resultado esperado en DEV

```text
Filas Silver                              28.825
Filas Gold                                28.825
optimization_queue_id distintos           28.825
round_cd distintos                         1.202
FK nulas                                       0
filas con timespent_qty                    1.177
scope_id = -1                             27.408
host_id = -1                                 216
```

Las cantidades se deben confirmar en la ejecución real.

---

## 11. Interpretación analítica

Una fila representa un documento de Optimization Queue.

```text
COUNT(*)                    documentos
COUNT(DISTINCT round_cd)    corridas del solver
```

`timespent_qty` tiene cobertura parcial. Un `AVG(timespent_qty)` considera
solamente las filas no nulas, por lo que no representa automáticamente todo el
universo.

`status = Pending` se conserva. Las métricas sobre ejecuciones finalizadas
deben filtrarse o segmentarse por el estado del solver.

---

## 12. Recreación segura

Antes del `DROP`:

```sql
SHOW TBLPROPERTIES optimistica.ind_ft_optimization_queue_optimistica
    ('external.table.purge');

ALTER TABLE optimistica.ind_ft_optimization_queue_optimistica
SET TBLPROPERTIES ('external.table.purge'='TRUE');
```

Luego:

```sql
DROP TABLE optimistica.ind_ft_optimization_queue_optimistica;
```

Verificar que el `LOCATION` quede vacío, incluida `metadata/`, antes de ejecutar
el nuevo DDL.

---

## 13. Pendientes para TEST

- Revalidar unicidad y completitud de `_id`.
- Revalidar que `round` siga informado.
- Medir claves resueltas a `-1` por dimensión.
- Confirmar los tipos reales de fechas.
- Confirmar que `timespent_minutes` siga siendo la medida oficial.
- Volver a medir la cobertura de `timespent_qty`.
- Revisar Power BI para distinguir documentos de rounds.
