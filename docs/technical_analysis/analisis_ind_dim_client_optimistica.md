# Análisis técnico — `optimistica.ind_dim_client_optimistica`

**Proyecto:** Optimística  
**Capa:** Gold  
**Fuente:** `optimistica.colgdispatchs`  
**Objeto:** Dimensión Client  
**Estado:** Diseño consolidado para recreación y validación en DEV  
**Versión:** 2.0

---

## 1. Resultado ejecutivo

La dimensión Client queda definida como una dimensión **SCD Tipo 1**, con una fila por código de cliente.

```text
client       -> client_cd
customername -> client_desc
```

Contrato final:

| Columna | Tipo | Regla |
|---|---|---|
| `client_id` | `INT` | Clave sustituta. `-1` identifica el miembro desconocido |
| `client_cd` | `STRING` | `TRIM(colgdispatchs.client)` |
| `client_desc` | `STRING` | `TRIM(colgdispatchs.customername)` |
| `load_process_id` | `BIGINT` | Corrida que insertó o modificó por última vez la versión vigente |

Se corrige el nombre heredado:

```text
clientname_desc -> client_desc
```

---

## 2. Evidencia confirmada en DEV

Silver presenta tres combinaciones funcionales:

| `client_cd` | `client_desc` | `customerapies` | `center` | Filas |
|---|---|---|---|---:|
| `0004` | `TERMINAL PLAZA HUINCUL` | vacío | `0004` | 10 |
| `0012` | `TERMINAL SAN LORENZO` | vacío | `0012` | 5 |
| `2000107350-YP01-01-01` | `AUTOMOVIL CLUB ARGENTINO` | `01203` | `0012` | 20 |

Las consultas sobre Silver dieron:

```text
client_cd con más de una descripción = 0
client nulo o vacío                   = 0
customername nulo o vacío             = 0
client = 'N/A'                         = 0
```

Los registros `0004` y `0012` no parecen un error de carga: en esos despachos la terminal aparece como cliente o destinatario funcional. El tercer código corresponde a un cliente externo.

---

## 3. Grano y comportamiento

### Grano

> Una fila por `TRIM(client)`.

### Tipo

SCD Tipo 1:

```text
código nuevo              -> INSERT
descripción modificada    -> UPDATE
sin cambios               -> no escribir
```

No se conserva historial de nombres.

La clave sustituta `client_id` permanece estable cuando cambia `client_desc`.

### Semántica de `load_process_id`

> Corrida que escribió la versión vigente de la fila.

Una reejecución sin cambios no modifica `load_process_id`.

---

## 4. Nulos y miembro desconocido

El grano provisional de la fact Dispatch es:

```text
code + productcode
```

`client` no forma parte de ese grano, por lo que se trata como referencia opcional.

Reglas:

```text
client nulo o vacío
-> excluir del catálogo
-> registrar cantidad y ejemplos
-> la fact usa client_id = -1

client informado + customername nulo/vacío
-> FAIL
```

Miembro desconocido:

```text
client_id   = -1
client_cd   = 'N/A'
client_desc = 'N/A'
```

La fila `-1`:

- se inserta por `append` solo si falta;
- no participa del `MERGE`;
- no se reescribe;
- conserva el `load_process_id` de su primera inserción.

---

## 5. Manejo de conflictos

Si un mismo `client_cd` aparece con más de una `client_desc`, el job falla.

No se elige una versión automáticamente.

El error muestra ejemplos con:

```text
client_cd
client_desc
_id
createdat
objectid_created_at
```

La resolución debe hacerse funcionalmente o en origen.

---

## 6. `customerapies`

`customerapies` no se incorpora al contrato Gold actual.

Motivos:

- viene vacío para los clientes `0004` y `0012`;
- solo aparece informado como `01203` para Automóvil Club Argentino;
- todavía no está confirmado si representa región, organización, canal, agrupador comercial u otra jerarquía;
- incorporarlo ahora podría mezclar conceptos de cliente con otra dimensión.

Queda como validación funcional obligatoria para TEST.

---

## 7. Problemas de la implementación heredada

El script heredado no debe ejecutarse sin reemplazo porque:

1. Lee `optimistica.colgdisptachs`, nombre incorrecto.
2. Usa `clientname_desc` en lugar de `client_desc`.
3. Castea `load_process_id` como `INT`.
4. Genera IDs antes de separar los clientes nuevos.
5. Actualiza todas las coincidencias aunque la descripción no cambie.
6. Modifica innecesariamente `load_process_id`.
7. No aplica `TRIM`.
8. Solo filtra códigos nulos; no trata vacíos.
9. No distingue cliente opcional de descripción faltante.
10. No detecta un código con nombres contradictorios.
11. No valida contratos de origen y destino.
12. No valida duplicados o corrupción previa.
13. No relee ni valida el resultado posterior.
14. Usa `timeParserPolicy = LEGACY`.
15. No incorpora miembro desconocido.
16. No refresca metadata después de escrituras.
17. No documenta el requisito de escritor único.

---

## 8. Controles del job consolidado

### Antes de escribir

- Silver debe existir y no estar vacía.
- `_id`, `client`, `customername`, `createdat` y `objectid_created_at` deben tener tipos compatibles.
- Gold debe coincidir exactamente con el contrato esperado.
- `client = 'N/A'` provoca error por colisión.
- Si `client` está informado, `client_desc` es obligatoria.
- Un código no puede tener varias descripciones.
- `client_id` y `client_cd` deben ser únicos en Gold.
- Solo `client_id = -1` puede ser no positivo.
- Si existe el miembro `-1`, debe ser `N/A / N/A`.

### Durante la escritura

- Clientes sin código se excluyen y se registran.
- El miembro desconocido se inserta solo si falta.
- Se refresca metadata después del `append`.
- Los IDs se asignan únicamente a clientes nuevos.
- El máximo se calcula solo sobre IDs positivos.
- Solo clientes nuevos o modificados participan del `MERGE`.
- Las filas sin cambios conservan su `load_process_id`.

### Después de escribir

- Se refresca metadata antes de releer.
- Debe existir exactamente una fila `client_id = -1`.
- Los demás IDs deben ser positivos.
- No puede haber IDs ni códigos duplicados.
- Todos los clientes válidos de Silver deben existir en Gold.
- La descripción vigente debe coincidir con Silver.

---

## 9. Generación de claves

```text
client_id = MAX(client_id positivo) + ROW_NUMBER()
```

El orden es por `client_cd`.

Requiere un único escritor. No deben ejecutarse dos cargas concurrentes sobre la dimensión.

---

## 10. DDL consolidado

Características:

```text
Iceberg                    versión 2
Formato                    Parquet
Compresión                 ZSTD
Partición                  ninguna
Modo de escritura          merge-on-read
client_id                  INT
load_process_id            BIGINT
LOCATION                   confirmado sobre la tabla heredada
```

No se copian propiedades generadas por Iceberg como:

```text
current-schema
current-snapshot-id
current-snapshot-summary
metadata_location
previous_metadata_location
snapshot-count
uuid
```

---

## 11. Recreación

LOCATION confirmado:

```text
abfs://data@ycpzdrgstacdp001.dfs.core.windows.net/warehouse/tablespace/external/hive/dominios/industrializacion/optimistica/gold/ind_dim_client_optimistica
```

Antes del nuevo `CREATE`:

1. comprobar que no haya consumidores activos;
2. eliminar la tabla heredada con el procedimiento aprobado;
3. confirmar que el LOCATION, incluida `metadata/`, quede vacío;
4. ejecutar el nuevo DDL;
5. ejecutar el job PySpark.

No debe crearse la tabla sobre metadata Iceberg heredada.

---

## 12. Resultado esperado en DEV

Primera carga:

```text
Clientes distintos en Silver    : 3
Miembro desconocido             : insertado
Clientes nuevos                 : 3
Descripciones modificadas       : 0
Filas enviadas al MERGE         : 3
Filas finales en dimensión      : 4
```

Segunda carga sin cambios:

```text
Miembro desconocido             : ya existe
Clientes nuevos                 : 0
Descripciones modificadas       : 0
Filas enviadas al MERGE         : 0
```

No debe modificarse ningún `load_process_id`.

---

## 13. Validaciones SQL posteriores

### Contenido

```sql
SELECT
    client_id,
    client_cd,
    client_desc,
    load_process_id
FROM optimistica.ind_dim_client_optimistica
ORDER BY client_id;
```

### Unicidad

```sql
SELECT
    COUNT(*) AS filas,
    COUNT(DISTINCT client_id) AS ids_distintos,
    COUNT(DISTINCT client_cd) AS codigos_distintos
FROM optimistica.ind_dim_client_optimistica;
```

Esperado:

```text
filas             = 4
ids_distintos     = 4
codigos_distintos = 4
```

### Comparación con Silver

```sql
SELECT COUNT(*) AS clientes_faltantes_o_diferentes
FROM (
    SELECT DISTINCT
        TRIM(client) AS client_cd,
        TRIM(customername) AS client_desc
    FROM optimistica.colgdispatchs
    WHERE client IS NOT NULL
      AND TRIM(client) <> ''
) source
LEFT ANTI JOIN optimistica.ind_dim_client_optimistica target
    ON source.client_cd = target.client_cd
   AND source.client_desc = target.client_desc;
```

Esperado:

```text
clientes_faltantes_o_diferentes = 0
```

---

## 14. Lista acumulada de pendientes para TEST

### Fact Dispatch y grano

- Revalidar que `code + productcode` identifica una línea funcional.
- Verificar que una combinación no corresponda a varios `travelnumber`.
- Verificar que una combinación no corresponda a varios `opnumber`.
- Revalidar que `code = opnumber`.
- Revisar si `travelnumber`, `opnumber` o ambos deben conservarse como claves degeneradas.
- Confirmar que `volume`, `quantityamount` y `vehicle` sean constantes dentro del grano.

### Terminal

- Medir `center` nulo o vacío.
- Definir si `center` ausente es legítimo y debe usar `terminal_id = -1`, o si debe provocar FAIL.
- Revalidar unicidad `center -> terminal`.
- Revisar conflictos de descripciones.
- Confirmar que `center` mantiene el formato esperado.

### Vehicle

- Medir `vehicle` nulo o vacío y confirmar uso de `vehicle_id = -1`.
- Analizar si valores como `AB506SA` y `AB506SB` representan vehículos distintos, tractor y semirremolque, o componentes de una unidad.
- Confirmar el grano real de Vehicle.
- Revisar mayúsculas/minúsculas y reglas de normalización.
- Buscar colisiones con `N/A`.

### Product

- Medir nulos o vacíos en `productcode`.
- Medir nulos o vacíos en `product`.
- Buscar códigos con varias descripciones.
- Buscar colisión con `N/A`.
- Revisar ceros iniciales y códigos alfanuméricos.
- Revalidar que `productcode` forme parte del grano obligatorio de la fact.

### Client

- Medir `client` nulo o vacío.
- Confirmar que los nulos deban usar `client_id = -1`.
- Buscar clientes con varios nombres.
- Revisar casos donde `client = center`.
- Confirmar si una terminal puede actuar legítimamente como cliente o destinatario.
- Determinar el significado funcional de `customerapies`.
- Definir si `customerapies` debe ser atributo de Client, clave de otra dimensión o quedar fuera.
- Buscar colisión con `N/A`.
- Revisar formato y dominio de `client_cd`.

### Convenciones comunes

- Confirmar contratos físicos de tipos en CDE Spark.
- Validar compatibilidad `timestamp` / `timestamp_ntz`.
- Confirmar que los jobs se ejecuten con un único escritor.
- Probar primera carga, reejecución sin cambios, inserción nueva y actualización SCD1.
- Validar que `load_process_id` no cambie en filas sin modificaciones.
- Confirmar comportamiento de `refreshTable` después de `append` y `MERGE`.
- Medir snapshots y archivos pequeños para definir housekeeping Iceberg.
- Confirmar si se mantiene `merge-on-read` o se evalúa `copy-on-write` para dimensiones pequeñas.

---

## 15. Decisión final

```text
Fuente                  optimistica.colgdispatchs
Grano dimensión         una fila por TRIM(client)
Clave natural           client_cd
Descripción             client_desc
Clave sustituta         client_id INT
Tipo                    SCD Tipo 1
Miembro desconocido     -1 / N/A / N/A
client ausente          excluir y resolver a -1 en la fact
client informado
sin customername        FAIL
customerapies           pendiente de definición
load_process_id         BIGINT
Carga                   MERGE selectivo
Partición               ninguna
Concurrencia            un único escritor
Estado                   listo para recrear y validar en DEV
```
