# Modelo estrella — Optimística

Contrato lógico vigente de la capa Gold, alineado con los DDL de `ddl/gold/`.

El dominio contiene dos tablas de hechos:

1. Despachos, con origen Silver en `optimistica.colgdispatchs`.
2. Cola de optimización, con origen Silver en `optimistica.colgappoptimizationqueue`.

La dimensión Scenario es compartida por ambos modelos. Scenario Attached depende además de Scenario.

## Diagrama

```mermaid
erDiagram
    ind_dim_terminal_optimistica ||--o{ ind_ft_dispatch_optimistica : terminal_id
    ind_dim_vehicle_optimistica ||--o{ ind_ft_dispatch_optimistica : vehicle_id
    ind_dim_product_optimistica ||--o{ ind_ft_dispatch_optimistica : product_id
    ind_dim_client_optimistica ||--o{ ind_ft_dispatch_optimistica : client_id
    ind_dim_businessunit_optimistica ||--o{ ind_ft_dispatch_optimistica : businessunit_id
    ind_dim_scenario_optimistica ||--o{ ind_ft_dispatch_optimistica : scenario_id

    ind_dim_scenario_optimistica ||--o{ ind_ft_optimization_queue_optimistica : scenario_id
    ind_dim_scenario_optimistica ||--o{ ind_dim_scenarioattached_optimistica : scenario_id
    ind_dim_scenarioattached_optimistica ||--o{ ind_ft_optimization_queue_optimistica : scenarioattached_id
    ind_dim_scope_optimistica ||--o{ ind_ft_optimization_queue_optimistica : scope_id
    ind_dim_host_optimistica ||--o{ ind_ft_optimization_queue_optimistica : host_id
    ind_dim_status_optimistica ||--o{ ind_ft_optimization_queue_optimistica : status_id
```

## Hecho de despachos

### `optimistica.ind_ft_dispatch_optimistica`

**Grano:** una fila por documento Silver, identificada por `dispatch_id = colgdispatchs._id`.

| Columna | Tipo | Rol |
|---|---|---|
| `dispatch_id` | STRING | PK lógica |
| `terminal_id` | INT | FK Terminal |
| `vehicle_id` | INT | FK Vehicle |
| `product_id` | INT | FK Product |
| `client_id` | INT | FK Client |
| `businessunit_id` | INT | FK Business Unit |
| `scenario_id` | INT | FK Scenario |
| `travelnumber_cd` | STRING | Número de viaje |
| `dispatchnumber_cd` | STRING | Código de despacho proveniente de `Silver.code` |
| `departure_dttm` | TIMESTAMP | Fecha y hora de salida |
| `arrival_dttm` | TIMESTAMP | Fecha y hora de llegada |
| `volume_qty` | DECIMAL(18,6) | Volumen |
| `quantityamount_qty` | DECIMAL(18,6) | Cantidad |
| `deleted_ind` | BOOLEAN | Eliminación lógica |
| `confirmed_ind` | BOOLEAN | Confirmación |
| `load_process_id` | BIGINT | Corrida que reconstruyó la fact |

Dispatch no incluye `dw_dttm` porque la fuente Silver vigente no contiene `dwdate`.

### Dimensiones de despachos

| Dimensión | Grano o clave natural | Atributos vigentes |
|---|---|---|
| `ind_dim_terminal_optimistica` | `terminal_cd = TRIM(center)` | `terminal_id`, `terminal_cd`, `terminal_desc`, `load_process_id` |
| `ind_dim_vehicle_optimistica` | `vehicle_cd = TRIM(vehicle)` | `vehicle_id`, `vehicle_cd`, `load_process_id` |
| `ind_dim_product_optimistica` | `product_cd = TRIM(productcode)` | `product_id`, `product_cd`, `product_desc`, `load_process_id` |
| `ind_dim_client_optimistica` | `client_cd = TRIM(client)` | `client_id`, `client_cd`, `client_desc`, `load_process_id` |
| `ind_dim_businessunit_optimistica` | `businessunit_desc = TRIM(businessunit)` | `businessunit_id`, `businessunit_desc`, `areadescription_desc`, `load_process_id` |

## Hecho de la cola de optimización

### `optimistica.ind_ft_optimization_queue_optimistica`

**Grano:** una fila por documento Silver, identificada por `optimization_queue_id = colgappoptimizationqueue._id`.

| Columna | Tipo | Rol |
|---|---|---|
| `optimization_queue_id` | STRING | PK lógica |
| `scenario_id` | INT | FK Scenario |
| `scenarioattached_id` | INT | FK Scenario Attached |
| `scope_id` | INT | FK Scope |
| `host_id` | INT | FK Host |
| `status_id` | INT | FK Status del solver |
| `operation_type_cd` | STRING | Tipo de operación |
| `round_cd` | STRING | Código de ronda; puede repetirse |
| `checked_ind` | BOOLEAN | Indicador de revisión |
| `fecha_inicial_dttm` | TIMESTAMP | Inicio de ejecución |
| `fecha_final_dttm` | TIMESTAMP | Fin de ejecución |
| `scenario_horizon_planning_dttm` | TIMESTAMP | Horizonte del documento/corrida |
| `timespent_qty` | DECIMAL(18,6) | Tiempo informado por el solver en minutos |
| `last_optimization_user_cd` | STRING | Identificador Mongo del último usuario |
| `dw_dttm` | TIMESTAMP | Fecha técnica de DW |
| `dw_entity_pk_cd` | STRING | Identificador técnico de entidad |
| `load_process_id` | BIGINT | Corrida que reconstruyó la fact |

### Dimensiones de Optimization Queue

| Dimensión | Grano o clave natural | Atributos vigentes |
|---|---|---|
| `ind_dim_scope_optimistica` | `scope_desc = TRIM(scope)` | `scope_id`, `scope_desc`, `load_process_id` |
| `ind_dim_host_optimistica` | `host_desc = TRIM(host)` | `host_id`, `host_desc`, `load_process_id` |
| `ind_dim_status_optimistica` | `status_desc = TRIM(status)` | `status_id`, `status_desc`, `load_process_id` |
| `ind_dim_scenarioattached_optimistica` | `scenarioattached_name_desc = TRIM(scenarioattached_name)` | `scenarioattached_id`, `scenarioattached_name_desc`, `scenario_id`, `scenarioattached_status_desc`, `published_ind`, `publishdate_dttm`, `comments_desc`, `load_process_id` |

`status_desc` representa el resultado del solver y no debe confundirse con `scenarioattached_status_desc`, que describe el estado del workflow.

## Dimensión Scenario compartida

### `optimistica.ind_dim_scenario_optimistica`

**Clave natural:** `scenario_cd`, obtenida de `scenario_id` en Optimization Queue o `scenarioid` en Dispatch.

| Columna | Tipo | Rol |
|---|---|---|
| `scenario_id` | INT | PK sustituta |
| `scenario_cd` | INT | Clave natural |
| `scenario_name_desc` | STRING | Nombre vigente |
| `scenario_context_desc` | STRING | Contexto vigente |
| `scenario_description_desc` | STRING | Descripción vigente |
| `load_process_id` | BIGINT | Corrida que insertó o actualizó la fila |

`scenario_horizon_planning_dttm` no pertenece a esta dimensión: varía por corrida y se conserva en el hecho de Optimization Queue.

## Reglas de integridad

- El miembro desconocido utiliza la clave sustituta `-1`.
- Una clave natural nula o vacía se resuelve contra el miembro desconocido cuando el contrato del objeto lo permite.
- Una clave natural informada que no exista en su dimensión provoca error antes de escribir la fact.
- Ninguna FK de las tablas de hechos debe quedar en `NULL`.
- Las facts se reconstruyen completamente desde Silver.
- Las dimensiones aplican el comportamiento SCD definido en sus análisis técnicos y jobs correspondientes.
