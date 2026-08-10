# Análisis técnico — `optimistica.ind_dim_businessunit_optimistica`

**Proyecto:** Optimística  
**Capa:** Gold  
**Fuente:** `optimistica.colgdispatchs`  
**Objeto:** Dimensión Business Unit  
**Estado:** Diseño provisional para DEV; contrato funcional pendiente de TEST  
**Versión:** 2.0

---

## 1. Resultado ejecutivo

En DEV no existe información funcional para Business Unit:

```text
filas Silver                    = 35
businessunit nulo o vacío       = 35
areadescription nulo o vacío    = 35
businessunit distintos          = 0
areadescription distintas       = 0
```

Por eso la tabla heredada está vacía.

Se conserva provisionalmente el contrato heredado, corrigiendo `load_process_id` a `BIGINT` y agregando el miembro desconocido:

| Columna | Tipo | Regla provisional |
|---|---|---|
| `businessunit_id` | `INT` | Clave sustituta. `-1` identifica el desconocido |
| `businessunit_desc` | `STRING` | `TRIM(colgdispatchs.businessunit)` |
| `areadescription_desc` | `STRING` | `TRIM(colgdispatchs.areadescription)` |
| `load_process_id` | `BIGINT` | Corrida que insertó o modificó la versión vigente |

---

## 2. Qué está confirmado y qué no

### Confirmado en DEV

- Existen las columnas `businessunit` y `areadescription`.
- Ambas son `STRING`.
- Las 35 filas vienen con ambos valores ausentes.
- La tabla heredada tiene cero registros.
- El `LOCATION` quedó confirmado.
- `load_process_id INT` no sirve para identificadores de 14 dígitos.

### Pendiente funcional

- Si `businessunit` es código, descripción o valor compuesto.
- Si `businessunit_desc` es el nombre correcto.
- Si `areadescription` es atributo de Business Unit.
- Si una Business Unit puede tener varias áreas.
- Si la dimensión debe existir separadamente.
- Si el comportamiento definitivo debe ser SCD1 o insert-only.

---

## 3. Diseño provisional

### Grano

> Una fila por `TRIM(businessunit)`.

### Tipo

SCD Tipo 1 provisional:

```text
Business Unit nueva       -> INSERT
área modificada           -> UPDATE
sin cambios               -> no escribir
```

### `load_process_id`

Representa la corrida que escribió la versión vigente. Una fila sin cambios no se reescribe.

---

## 4. Nulos y miembro desconocido

Reglas:

```text
businessunit ausente + areadescription ausente
-> excluir del catálogo
-> registrar cantidad y ejemplos
-> fact usa businessunit_id = -1

businessunit informado + areadescription ausente
-> FAIL

businessunit ausente + areadescription informada
-> FAIL
```

No se completan datos parciales con `N/A`, porque eso inventaría semántica.

Miembro desconocido:

```text
businessunit_id       = -1
businessunit_desc     = 'N/A'
areadescription_desc  = 'N/A'
```

Se inserta solo si falta, no participa del `MERGE` y no se reescribe.

---

## 5. Conflictos

Si un mismo `businessunit_desc` aparece con más de un `areadescription_desc`, el job falla.

El log incluye:

```text
businessunit_desc
areadescription_desc
_id
createdat
objectid_created_at
```

No se selecciona un área arbitrariamente.

---

## 6. Problemas del script heredado

El script heredado no debe reutilizarse sin reemplazo porque:

1. usa `optimistica.colgdisptachs`;
2. usa `load_process_id INT`;
3. asigna IDs antes de detectar valores nuevos;
4. actualiza aunque no haya cambios;
5. no aplica `TRIM`;
6. no distingue ambos nulos de datos parciales;
7. no detecta varias áreas por Business Unit;
8. no valida contratos de origen y destino;
9. no incorpora el miembro `-1`;
10. no valida el resultado;
11. no refresca metadata;
12. usa `timeParserPolicy = LEGACY`;
13. no documenta el requisito de escritor único.

---

## 7. Controles del job consolidado

### Antes de escribir

- Silver debe existir y no estar vacía.
- Se validan `_id`, `businessunit`, `areadescription`, `createdat` y `objectid_created_at`.
- Gold debe respetar exactamente el contrato esperado.
- `N/A` está reservado.
- Datos parcialmente informados provocan FAIL.
- Una Business Unit no puede tener varias áreas.
- Los IDs y valores naturales deben ser únicos.

### Durante la escritura

- Ambos atributos ausentes se excluyen y contabilizan.
- El miembro desconocido se inserta solo si falta.
- Se ejecuta `refreshTable` después del `append`.
- Los IDs se asignan solo a valores nuevos.
- `MAX` considera solo IDs positivos.
- Solo nuevos o modificados participan del `MERGE`.

### Después de escribir

- Se ejecuta `refreshTable` antes de releer.
- Debe existir exactamente una fila `-1`.
- Los demás IDs deben ser positivos.
- Todo el catálogo válido de Silver debe existir en Gold.
- El área debe coincidir con Silver.

---

## 8. Resultado esperado en DEV

Primera carga:

```text
Filas leidas de Silver          : 35
Filas sin Business Unit         : 35
Business Units distintas        : 0
Miembro desconocido             : insertado
Business Units nuevas           : 0
Areas modificadas               : 0
Filas enviadas al MERGE         : 0
Filas finales en dimension      : 1
```

Segunda carga:

```text
Miembro desconocido             : ya existe
Business Units nuevas           : 0
Areas modificadas               : 0
Filas enviadas al MERGE         : 0
Filas finales en dimension      : 1
```

---

## 9. DDL y recreación

`LOCATION` confirmado:

```text
abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_businessunit_optimistica
```

Antes del nuevo `CREATE`:

1. eliminar la tabla heredada;
2. verificar que el `LOCATION`, incluida `metadata/`, quede vacío;
3. ejecutar el DDL;
4. ejecutar el job;
5. confirmar que DEV quede únicamente con el miembro `-1`.

No se copian propiedades generadas por Iceberg como `metadata_location`, `uuid`, `current-schema` o `snapshot-count`.

---

## 10. Validaciones SQL posteriores

```sql
SELECT
    businessunit_id,
    businessunit_desc,
    areadescription_desc,
    load_process_id
FROM optimistica.ind_dim_businessunit_optimistica
ORDER BY businessunit_id;
```

Esperado:

```text
-1 | N/A | N/A | <load_process_id>
```

```sql
SELECT
    COUNT(*) AS filas,
    COUNT(DISTINCT businessunit_id) AS ids_distintos,
    COUNT(DISTINCT businessunit_desc) AS valores_distintos
FROM optimistica.ind_dim_businessunit_optimistica;
```

Esperado:

```text
filas             = 1
ids_distintos     = 1
valores_distintos = 1
```

---

## 11. Pendientes específicos para TEST

- Medir nulos y vacíos en `businessunit`.
- Medir nulos y vacíos en `areadescription`.
- Buscar casos parcialmente informados.
- Confirmar si `businessunit` es código, descripción o valor compuesto.
- Decidir si debe renombrarse a `businessunit_cd`.
- Confirmar si `areadescription` depende únicamente de `businessunit`.
- Buscar una Business Unit asociada a varias áreas.
- Determinar si el área es atributo mutable.
- Definir si la dimensión final es SCD1 o insert-only.
- Confirmar si Business Unit merece una dimensión independiente.
- Buscar colisiones con `N/A`.
- Confirmar si la fact debe mapear ausencias a `businessunit_id = -1`.

---

## 12. Lista acumulada de pendientes para TEST

### Fact Dispatch

- Revalidar que `code + productcode` identifica una línea funcional.
- Comprobar que no corresponda a varios `travelnumber` u `opnumber`.
- Revalidar `code = opnumber`.
- Definir claves degeneradas.
- Confirmar estabilidad de `volume`, `quantityamount` y `vehicle`.

### Terminal

- Medir `center` nulo o vacío.
- Definir si usa `terminal_id = -1` o provoca FAIL.
- Revalidar `center -> terminal`.
- Revisar conflictos y formato.

### Vehicle

- Medir `vehicle` nulo o vacío.
- Confirmar uso de `vehicle_id = -1`.
- Confirmar si valores similares representan vehículos distintos o componentes.
- Revisar normalización y colisiones con `N/A`.

### Product

- Medir nulos en `productcode` y `product`.
- Buscar varias descripciones por código.
- Revisar `N/A`, ceros iniciales y códigos alfanuméricos.
- Revalidar que `productcode` sea obligatorio para el grano.

### Client

- Medir `client` nulo o vacío.
- Confirmar uso de `client_id = -1`.
- Buscar varios nombres por cliente.
- Revisar casos `client = center`.
- Definir el significado y destino de `customerapies`.

### Business Unit

- Ejecutar todos los pendientes específicos de la sección anterior.
- No promover el contrato a definitivo sin datos TEST.

### Convenciones comunes

- Validar tipos en CDE Spark y compatibilidad `timestamp/timestamp_ntz`.
- Confirmar ejecución con un único escritor.
- Probar primera carga, reejecución, inserción y cambio SCD1.
- Confirmar que `load_process_id` no cambie sin modificaciones.
- Confirmar `refreshTable` después de `append` y `MERGE`.
- Definir housekeeping Iceberg.
- Evaluar `merge-on-read` frente a `copy-on-write`.

---

## 13. Decisión final provisional

```text
Fuente                  optimistica.colgdispatchs
Grano provisional       una fila por TRIM(businessunit)
Clave natural           businessunit_desc
Atributo                 areadescription_desc
Clave sustituta         businessunit_id INT
Tipo provisional        SCD Tipo 1
Miembro desconocido     -1 / N/A / N/A
ambos ausentes          excluir y resolver a -1
dato parcial            FAIL
load_process_id         BIGINT
Carga                   MERGE selectivo
Partición               ninguna
Concurrencia            un único escritor
Estado                   listo para validar en DEV
Contrato funcional      pendiente de TEST
```
