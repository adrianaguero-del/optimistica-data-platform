# Análisis técnico — `optimistica.ind_dim_product_optimistica` (v3)

**Proyecto:** Optimística
**Capa:** Gold
**Fuente:** `optimistica.colgdispatchs`
**Objeto:** Dimensión Product
**Estado:** Diseño consolidado con la regla de nulos alineada, pendiente de ejecución en DEV
**Versión del documento:** 3.0, consolidada como documentación vigente.

---

## 1. Resultado ejecutivo

La dimensión Product queda definida como **SCD Tipo 1**, una fila por código de
producto. El contrato de columnas **no cambia** respecto de la v2; lo que
cambia es la **regla ante `productcode` nulo/vacío**, que estaba justificada
en el grano descartado `code + productcode`.

```text
productcode -> product_cd
product     -> product_desc
```

| Columna | Tipo | Regla |
|---|---|---|
| `product_id` | `INT` | Clave sustituta. `-1` identifica el miembro desconocido |
| `product_cd` | `STRING` | `TRIM(colgdispatchs.productcode)` |
| `product_desc` | `STRING` | `TRIM(colgdispatchs.product)` |
| `load_process_id` | `BIGINT` | Corrida que insertó o modificó la versión vigente |

`product_cd` se conserva como `STRING` para no perder ceros iniciales ni
imponer un dominio numérico no confirmado.

---

## 2. Cambio de regla y registro de decisión

### 2.1 Regla vigente (v2 del job)

```text
productcode nulo/vacío                  -> se excluye del catálogo (se loguea
                                           cuántas filas); la fact resolverá
                                           FK = -1
productcode informado, product ausente  -> FAIL (dato parcial; no se rellena
                                           con N/A ni se descarta)
productcode informado sin match         -> FAIL (regla de la fact, sin cambio)
```

### 2.2 Por qué

La regla anterior (`productcode` nulo → FAIL) se justificaba con el grano
funcional provisional de la fact `code + productcode`, que fue **descartado**:
la Fact Dispatch tiene grano por `_id`. Sin ese grano, no queda motivo para
apartarse de la convención general, aplicada en Vehicle, Client, Scope y Host:
clave natural ausente → excluir del catálogo y resolver a `-1` en la fact.

Con este cambio, **Terminal vuelve a ser la única dimensión que falla ante
clave nula** (excepción provisional, a revalidar en TEST), como declara el
registro de decisiones del proyecto.

La regla de dato parcial (código informado sin descripción → FAIL) espeja el
criterio de BusinessUnit: no se completan datos parciales con `N/A`.

### 2.3 Asiento para el registro de decisiones (§14 del super prompt)

```text
Definición anterior:  Product con FAIL ante productcode nulo/vacío,
                      justificado en el grano code + productcode
Estado:               REEMPLAZADO
Reemplazada por:      excluir del catálogo + FK -1 en la fact;
                      FAIL solo ante dato parcial (código sin descripción)
Motivo:               el grano que justificaba el FAIL fue descartado
                      (fact por _id); alineación con la convención general
Fecha:                2026-08-05
```

En DEV el cambio no altera ningún resultado: hay 0 nulos, así que las dos
reglas se comportan idéntico. La diferencia es cómo reacciona el job en TEST.

---

## 3. Evidencia confirmada en DEV [CONFIRMADO 2026-08-05]

### 3.1 Silver

```text
filas                                  35
productcode nulo o vacío                0
product nulo o vacío                    0
productcode = 'N/A'                     0
códigos distintos                       6
códigos con más de una descripción      0
```

Catálogo actual:

| `product_cd` | `product_desc` |
|---|---|
| `401200` | `D.Diesel 500` |
| `405200` | `INFINIA DIESEL` |
| `409700` | `NAFTA SUPER XXI` |
| `409900` | `INFINIA` |
| `535500` | `Fame` |
| `853900` | `Etanol` |

El mapeo heredado es semánticamente correcto; no existe la inversión
código↔descripción detectada en Terminal.

### 3.2 Estado de la heredada antes del drop [CONFIRMADO 2026-08-05]

```text
6 filas · product_id 1 a 6 · sin miembro -1
load_process_id = 1 en las 6 filas
```

Dos confirmaciones adicionales de defectos heredados: no incorpora miembro
desconocido y el `load_process_id` no identifica ninguna corrida real
(valor trivial `1`, además de estar tipado como `INT`).

---

## 4. Grano y comportamiento

```text
Grano                una fila por TRIM(productcode)
Tipo                 SCD Tipo 1
código nuevo         -> INSERT
descripción cambiada -> UPDATE
sin cambios          -> no se escribe; load_process_id no se toca
```

No se conserva historial de descripciones. La clave sustituta `product_id`
permanece estable cuando cambia `product_desc`.

---

## 5. Manejo de conflictos

Si un `product_cd` aparece con más de una `product_desc`, el job **falla** e
imprime hasta 50 ejemplos con `product_cd`, `product_desc`, `_id`,
`createdat` y `objectid_created_at`.

No se desempata por `batch_id`, `createdat` ni `objectid_created_at`: Silver
es una fila por `_id`, las reinserciones técnicas repiten contenido, y
`objectid_created_at` fecha la reinserción, no una modificación funcional del
catálogo. La resolución debe ser funcional o corregirse en origen.

El punto ciego de `countDistinct` con NULL no aplica al conteo de conflictos:
las descripciones nulas con código informado ya hicieron fallar el job antes
(regla de dato parcial).

---

## 6. Problemas de la implementación heredada (referencia)

El script heredado (`SP_DIM_PRODUCT_optimistica.py`, del desarrollador
anterior; solo referencia histórica) no debe ejecutarse porque:

1. Lee `optimistica.colgdisptachs`, nombre con typo.
2. Castea `load_process_id` como `INT`.
3. Genera IDs antes de separar los códigos realmente nuevos.
4. Actualiza todas las coincidencias aunque la descripción no cambie.
5. Modifica innecesariamente `load_process_id`.
6. No aplica `TRIM`.
7. Solo filtra códigos nulos; no valida vacíos ni descripciones faltantes.
8. No detecta un código con descripciones contradictorias.
9. No valida el contrato físico de Silver ni Gold.
10. No valida duplicados o corrupción preexistente en el destino.
11. No relee ni valida el resultado después del `MERGE`.
12. Usa `timeParserPolicy = LEGACY`.
13. No incorpora el miembro desconocido (confirmado por lectura de la tabla).
14. `MAX(id) + ROW_NUMBER()` sin documentar como operación de escritor único.

---

## 7. Miembro desconocido

```text
product_id   = -1
product_cd   = 'N/A'
product_desc = 'N/A'
```

- Se inserta por `append` separado solo si falta.
- No participa del `MERGE` y no se reescribe nunca.
- Conserva el `load_process_id` de su primera inserción.
- `MAX(id)` para IDs nuevos se calcula solo sobre IDs positivos.
- Protege la integridad referencial cuando un despacho llega sin
  `productcode` (la fact resuelve `-1`) o ante integraciones futuras.

---

## 8. Controles del job v2

### Antes de escribir

- Silver existe y no está vacía; contrato de origen por nombre + tipo
  (`_id`, `productcode`, `product`, `createdat`, `objectid_created_at`;
  timestamps aceptan `timestamp` y `timestamp_ntz`).
- Destino con contrato exacto de 4 columnas.
- Filas sin `productcode`: se cuentan, se loguean y se excluyen (no FAIL).
- `productcode` informado sin `product` → FAIL (dato parcial).
- `product_cd = 'N/A'` → FAIL (colisión con el valor reservado).
- Un código con más de una descripción → FAIL con ejemplos.
- Destino: IDs y códigos únicos; solo `-1` puede ser no positivo; si existe
  el miembro `-1`, contiene exactamente `N/A / N/A`.

### Durante la escritura

- Miembro desconocido solo si falta, por `append` separado + `refreshTable`.
- IDs nuevos: `MAX(product_id positivo) + ROW_NUMBER()` ordenado por
  `product_cd` (determinístico; exige un único escritor).
- Solo nuevos o modificados participan del `MERGE`.

### Después de escribir

- `refreshTable` + relectura y revalidación completa del destino.
- Exactamente una fila `-1`.
- Cobertura: todos los códigos del catálogo están en la dimensión.
- La descripción vigente coincide con Silver (eqNullSafe).

---

## 9. DDL v2 y recreación

El contrato de columnas no cambia. El DDL v2 agrega
`'external.table.purge'='true'` (unifica criterio con Terminal, Vehicle,
ScenarioAttached v2 y las facts); si se decide no incluirla, se borra esa
línea sin otro cambio.

LOCATION confirmado con `SHOW CREATE TABLE` sobre la heredada:

```text
abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/
external/hive/dominios/industrializacion/optimistica/gold/
ind_dim_product_optimistica
```

La heredada **no** tiene `external.table.purge`. Secuencia de recreación:

1. Verificar vistas dependientes en `d_dim_cdp`.
2. `ALTER TABLE ... SET TBLPROPERTIES ('external.table.purge'='TRUE')` y
   verificar la propiedad.
3. `DROP TABLE` y comprobar LOCATION vacío, incluida `metadata/`.
4. Ejecutar el `CREATE` del DDL v2.
5. Cargar con el job. No crear la tabla nueva sobre metadata Iceberg
   heredada.

---

## 10. Resultado esperado en DEV

Primera carga:

```text
Filas leidas de Silver          : 35
Filas sin productcode (excluidas): 0
Productos distintos en Silver   : 6
Miembro desconocido             : insertado
Productos nuevos                : 6
Descripciones modificadas       : 0
Filas enviadas al MERGE         : 6
Filas finales en dimension      : 7
```

Segunda ejecución sin cambios: `desconocido ya existe · nuevos 0 ·
modificados 0 · sin MERGE`, ningún `load_process_id` se modifica.

---

## 11. Validaciones SQL posteriores

```sql
-- Unicidad y miembro desconocido (esperado: 7 / 7 / 7 / 1)
SELECT
    COUNT(*) AS filas,
    COUNT(DISTINCT product_id) AS ids_distintos,
    COUNT(DISTINCT product_cd) AS codigos_distintos,
    SUM(CASE WHEN product_id = -1 AND product_cd = 'N/A'
              AND product_desc = 'N/A' THEN 1 ELSE 0 END) AS miembro_desconocido
FROM optimistica.ind_dim_product_optimistica;

-- Contenido
SELECT product_id, product_cd, product_desc, load_process_id
FROM optimistica.ind_dim_product_optimistica
ORDER BY product_id;

-- Cobertura contra Silver (esperado: 0)
SELECT COUNT(*) AS productos_faltantes_o_diferentes
FROM (
    SELECT DISTINCT
        TRIM(productcode) AS product_cd,
        TRIM(product) AS product_desc
    FROM optimistica.colgdispatchs
    WHERE productcode IS NOT NULL AND TRIM(productcode) <> ''
) source
LEFT ANTI JOIN optimistica.ind_dim_product_optimistica target
    ON source.product_cd = target.product_cd
   AND source.product_desc = target.product_desc;
```

---

## 12. Pendientes para TEST

- Medir nulos o vacíos reales en `productcode` (activarán la exclusión + `-1`
  por primera vez) y en `product` (activarían el FAIL por dato parcial).
- Códigos con múltiples descripciones.
- Colisión con el valor reservado `N/A`.
- Presencia de ceros iniciales o códigos alfanuméricos.
- Estabilidad de `code = opnumber` (validación descriptiva de Dispatch).

---

## 13. Decisión final

```text
Fuente                  optimistica.colgdispatchs
Grano dimensión         una fila por TRIM(productcode)
Clave natural           product_cd
Descripción             product_desc
Clave sustituta         product_id INT
Tipo                    SCD Tipo 1
Miembro desconocido     -1 / N/A / N/A
productcode ausente     excluir del catálogo; la fact resuelve -1
código sin descripción  FAIL (dato parcial)
load_process_id         BIGINT
Carga                   MERGE selectivo
Partición               ninguna
Concurrencia            un único escritor
Estado                  listo para recrear y validar en DEV
```
