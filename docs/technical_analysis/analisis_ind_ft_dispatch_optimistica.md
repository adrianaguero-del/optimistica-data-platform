# Análisis técnico — `optimistica.ind_ft_dispatch_optimistica`

## 1. Decisión final

```text
Grano                  una fila por documento MongoDB
PK lógica              dispatch_id = Silver._id
Fuente                 optimistica.colgdispatchs
Modo de escritura      reconstrucción completa
```

La decisión mantiene la trazabilidad directa entre Silver y Gold.

Iceberg no impone físicamente una `PRIMARY KEY`. La unicidad de `dispatch_id`
se controla dentro del job.

---

## 2. Contrato definitivo

| Columna | Tipo | Fuente/regla |
|---|---|---|
| `dispatch_id` | `STRING` | Silver.`_id`; PK lógica |
| `terminal_id` | `INT` | FK: Silver.`center` = dimensión.`terminal_cd` |
| `vehicle_id` | `INT` | FK: Silver.`vehicle` = dimensión.`vehicle_cd` |
| `product_id` | `INT` | FK: Silver.`productcode` = dimensión.`product_cd` |
| `client_id` | `INT` | FK: Silver.`client` = dimensión.`client_cd` |
| `businessunit_id` | `INT` | FK: Silver.`businessunit` = dimensión.`businessunit_desc` |
| `scenario_id` | `INT` | FK: Silver.`scenarioid` = dimensión.`scenario_cd` |
| `travelnumber_cd` | `STRING` | `CAST(Silver.travelnumber AS STRING)` |
| `dispatchnumber_cd` | `STRING` | Silver.`code` |
| `departure_dttm` | `TIMESTAMP` | Silver.`departuredate` |
| `arrival_dttm` | `TIMESTAMP` | Silver.`arrivaldate` |
| `volume_qty` | `DECIMAL(18,6)` | Silver.`volume` |
| `quantityamount_qty` | `DECIMAL(18,6)` | Silver.`quantityamount` |
| `deleted_ind` | `BOOLEAN` | Silver.`deleted` |
| `confirmed_ind` | `BOOLEAN` | Silver.`confirmed` |
| `load_process_id` | `BIGINT` | argumento del job |

---

## 3. Campos retirados o remapeados

### `dw_dttm`

Se elimina del contrato porque Silver Dispatch no contiene `dwdate`.

No se reemplaza por:

```text
createdat
objectid_created_at
batch_id
```

Esos campos tienen significados técnicos distintos y no deben presentarse como
fecha de Data Warehouse.

### `dispatchnumber_cd`

La tabla heredada lo tomaba de `dispatchnumber`, pero en DEV ese campo está
nulo.

Se adopta:

```text
dispatchnumber_cd <- code
```

Evidencia DEV:

```text
code = opnumber en todos los registros evaluados
dispatchnumber está nulo en la muestra
```

`code` se conserva como atributo degenerado de la fact.

---

## 4. Resolución de claves foráneas

```text
clave natural nula/vacía             FK = -1
clave natural informada y existente  FK de la dimensión
clave natural informada sin match    FAIL
```

Esto evita que Gold contenga claves foráneas nulas.

El job registra cuántas filas resolvieron a `-1` para:

```text
terminal
vehicle
product
client
businessunit
scenario
```

En DEV se espera que `businessunit_id = -1` en las 35 filas porque
`businessunit` está completamente nulo.

---

## 5. Diferencias respecto del job heredado

El script heredado presenta estos problemas:

```text
origen optimistica.colgdisptachs
la tabla correcta es optimistica.colgdispatchs

terminal usa c.terminal
la clave natural correcta es c.center

vehicle une contra vehicle_desc
la dimensión definitiva usa vehicle_cd

dispatchnumber_cd usa dispatchnumber
en DEV dispatchnumber está nulo; se adopta code

reparsea fechas
Silver ya entrega departuredate y arrivaldate como timestamp

usa dwdate
el campo no existe en Silver Dispatch

deja FK nulas
el nuevo contrato exige ID válido o -1

load_process_id INT
el nuevo contrato exige BIGINT

sin validación de unicidad por _id
el nuevo job falla ante duplicados
```

El job heredado se usa solo como referencia.

---

## 6. Escritura

La fact se reconstruye completamente:

```python
fact.writeTo(DESTINO).overwrite(F.lit(True))
```

La condición `TRUE` reemplaza explícitamente todas las filas existentes. No se
realiza append ni merge por `_id`.

---

## 7. Validaciones previas

El job controla:

1. existencia de Silver, dimensiones y fact;
2. columnas requeridas en Silver;
3. contrato exacto de la fact;
4. exactamente un miembro `-1` en cada dimensión;
5. unicidad de IDs y claves naturales de las dimensiones;
6. Silver no vacía;
7. `_id` no nulo, no vacío y único;
8. ausencia de colisiones con el valor reservado `N/A`;
9. claves informadas sin correspondencia en dimensión;
10. que los joins no multipliquen ni pierdan documentos;
11. que ninguna FK quede nula;
12. cantidad de `travelnumber_cd` y `dispatchnumber_cd` nulos.

---

## 8. Validaciones posteriores

```text
COUNT(Gold)                    = COUNT(Silver)
COUNT(DISTINCT dispatch_id)    = COUNT(Gold)
dispatch_id de Gold            = dispatch_id de Silver
ninguna FK                     = NULL
MIN(load_process_id)           = parámetro actual
MAX(load_process_id)           = parámetro actual
```

El control `MIN/MAX(load_process_id)` confirma que el overwrite reemplazó la
carga anterior.

---

## 9. Resultado esperado en DEV

```text
Filas Silver                   35
Filas Gold                     35
dispatch_id distintos          35
FK nulas                        0
businessunit_id = -1           35
```

Los demás conteos de FK `-1` se deben confirmar durante la ejecución.

La tabla heredada contiene 114.281 filas y `dispatch_id` repetidos. El nuevo
overwrite debe reemplazar completamente ese contenido.

---

## 10. Impacto sobre las dimensiones

El grano por `_id` no modifica las dimensiones ya definidas:

```text
ind_dim_terminal_optimistica
ind_dim_vehicle_optimistica
ind_dim_product_optimistica
ind_dim_client_optimistica
ind_dim_businessunit_optimistica
ind_dim_scenario_optimistica
```

Se conservan sus claves sustitutas, miembros desconocidos y reglas de carga.

---

## 11. Recreación segura

Antes del `DROP`:

```sql
SHOW TBLPROPERTIES optimistica.ind_ft_dispatch_optimistica
    ('external.table.purge');

ALTER TABLE optimistica.ind_ft_dispatch_optimistica
SET TBLPROPERTIES ('external.table.purge'='TRUE');
```

Luego:

```sql
DROP TABLE optimistica.ind_ft_dispatch_optimistica;
```

Verificar que el `LOCATION` quede vacío, incluida `metadata/`, antes de ejecutar
el nuevo DDL.

---

## 12. Pendientes para TEST

- Revalidar unicidad y completitud de `_id`.
- Confirmar si `dispatchnumber` continúa nulo.
- Revalidar que `code` siga siendo el atributo correcto para
  `dispatchnumber_cd`.
- Medir claves resueltas a `-1` por dimensión.
- Confirmar tipos reales de fechas y medidas.
- Revalidar que `businessunit` siga ausente o comience a poblarse.
