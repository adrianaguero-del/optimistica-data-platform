# Análisis técnico — `optimistica.ind_dim_scope_optimistica`

## Decisión

Se conserva la dimensión Scope del modelo original.

```text
Grano         una fila por TRIM(scope)
Clave natural scope_desc
Tipo          insert-only
```

## Evidencia DEV

```text
Filas Silver           28.825
Scopes distintos            9
Scope nulo/vacío        27.408
Colisiones con N/A           0
```

Los nulos no se cargan en la dimensión. La fact debe resolverlos contra `scope_id = -1`.

## Contrato

| Columna | Tipo |
|---|---|
| `scope_id` | `INT` |
| `scope_desc` | `STRING` |
| `load_process_id` | `BIGINT` |

## Miembro desconocido

```text
scope_id        -1
scope_desc      N/A
load_process_id primera corrida
```

## Comportamiento

```text
scope nuevo      INSERT
scope existente  no escribir
scope nulo       excluir y usar -1 en la fact
```

No se usa `MERGE` porque Scope no tiene atributos mutables.

## Correcciones respecto del heredado

El script heredado se usa solo como referencia. Se corrigieron:

- `load_process_id INT` a `BIGINT`;
- asignación de IDs antes de detectar nuevos;
- ausencia de `TRIM`;
- falta de miembro desconocido;
- falta de validaciones;
- `timeParserPolicy = LEGACY`;
- falta de validación posterior.

## Resultado esperado en DEV

```text
9 scopes reales
1 miembro desconocido
10 filas finales
```

Validación:

```sql
SELECT
    COUNT(*) AS filas,
    COUNT(DISTINCT scope_id) AS ids,
    COUNT(DISTINCT scope_desc) AS scopes
FROM optimistica.ind_dim_scope_optimistica;
```

Esperado:

```text
filas  = 10
ids    = 10
scopes = 10
```

## Pendientes para TEST

- Revalidar cantidad y dominio de Scope.
- Medir nulos y vacíos.
- Buscar colisiones con `N/A`.
- Confirmar que Scope siga sin atributos adicionales.
- Confirmar que insert-only siga siendo suficiente.
