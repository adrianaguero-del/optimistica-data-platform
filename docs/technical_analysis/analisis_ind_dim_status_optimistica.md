# Análisis técnico — `optimistica.ind_dim_status_optimistica`

## Decisión

Se conserva la dimensión Status del modelo original.

```text
Grano         una fila por TRIM(status)
Clave natural status_desc
Tipo          insert-only
```

## Evidencia DEV

```text
Filas Silver          28.825
Estados distintos          3
Status nulo/vacío           0
Colisiones con N/A          0
```

Valores:

```text
Feasible
Pending
UserInterrupted
```

## Contrato

| Columna | Tipo |
|---|---|
| `status_id` | `INT` |
| `status_desc` | `STRING` |
| `load_process_id` | `BIGINT` |

## Miembro desconocido

```text
status_id        -1
status_desc      N/A
load_process_id  primera corrida
```

Aunque DEV no tiene nulos, el miembro `-1` mantiene integridad referencial futura.

## Comportamiento

```text
status nuevo      INSERT
status existente  no escribir
status nulo/vacío excluir y usar -1 en la fact
```

No se usa `MERGE` porque Status no tiene atributos mutables.

## Correcciones respecto del heredado

- `load_process_id INT` pasa a `BIGINT`;
- los IDs se asignan solo a valores nuevos;
- se aplica `TRIM`;
- se incorpora el miembro desconocido;
- se validan contratos, duplicados y resultado final;
- se reemplaza `timeParserPolicy = LEGACY` por `CORRECTED`.

## Resultado esperado en DEV

```text
3 estados reales
1 miembro desconocido
4 filas finales
```

Validación:

```sql
SELECT
    COUNT(*) AS filas,
    COUNT(DISTINCT status_id) AS ids,
    COUNT(DISTINCT status_desc) AS estados
FROM optimistica.ind_dim_status_optimistica;
```

Esperado:

```text
filas   = 4
ids     = 4
estados = 4
```

## Pendientes para TEST

- Revalidar cantidad y dominio de Status.
- Medir nulos y vacíos.
- Buscar colisiones con `N/A`.
- Confirmar que Status siga sin atributos adicionales.
- Confirmar que insert-only siga siendo suficiente.


## Aclaración semántica

`status_desc` representa el resultado o estado operativo del solver:

```text
Feasible
Pending
UserInterrupted
```

No debe confundirse con `scenarioattached_status_desc`, que representa el estado del workflow del escenario adjunto, por ejemplo `Inprogress` o `Completed`.

## Pendiente para la fact

`Pending` puede representar corridas todavía no finalizadas. Antes de calcular métricas como `AVG(timespent)` debe definirse si esas filas:

- se excluyen;
- se analizan por separado;
- o permanecen con una bandera de corrida incompleta.
