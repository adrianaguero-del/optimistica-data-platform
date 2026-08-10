# Optimística Data Platform

Procesos PySpark, contratos SQL y documentación del pipeline medallón de Optimística.

## Código oficial

- `pipelines/`: cargas Landing → STG/Bronze → Silver/Cleansed.
- `gold/dimensions/`: construcción de dimensiones Gold.
- `gold/facts/`: construcción de tablas de hechos Gold.
- `ddl/`: contratos Iceberg de Silver y Gold.
- `orchestration/`: componentes utilizados por NiFi.
- `docs/`: arquitectura y análisis técnicos vigentes.

El contenido de `legacy/sebas/` es histórico y no debe desplegarse.

## Estructura

```text
OPTIMISTICA_CODE/
├── pipelines/
│   ├── dispatch/
│   └── optimization_queue/
├── gold/
│   ├── dimensions/
│   └── facts/
├── ddl/
│   ├── silver/
│   └── gold/
├── orchestration/
│   └── nifi/
├── docs/
│   ├── architecture/
│   └── technical_analysis/
└── legacy/
    └── sebas/
```

## Flujos Silver

Cada fuente tiene dos jobs oficiales:

```text
Landing → STG/Bronze → Silver/Cleansed
```

Los jobs `landing_to_stg.py` aceptan opcionalmente una fecha `YYYY-MM-DD`; sin fecha procesan D-1 UTC. Los jobs `stg_to_silver.py` requieren un `load_process_id` positivo.

Ejemplo:

```text
spark-submit pipelines/dispatch/landing_to_stg.py 2026-08-05
spark-submit pipelines/dispatch/stg_to_silver.py 12345
```

## Orden de ejecución Gold

1. Completar Silver para Dispatch y Optimization Queue.
2. Ejecutar `dim_scenario.py`, que integra ambas fuentes.
3. Ejecutar las dimensiones de Dispatch: Terminal, Vehicle, Product, Client y Business Unit.
4. Ejecutar las dimensiones de Optimization Queue: Scope, Host y Status.
5. Ejecutar `dim_scenarioattached.py` después de Scenario.
6. Ejecutar `ft_dispatch.py` y `ft_optimization_queue.py` cuando sus dimensiones estén completas.

Las dimensiones que asignan claves mediante `MAX(id) + ROW_NUMBER()` requieren un único escritor concurrente.

## DDL

- `ddl/silver/dispatch/`: contratos Landing, STG y Silver de Dispatch.
- `ddl/silver/optimization_queue/`: contratos Landing, STG y Silver de Optimization Queue.
- `ddl/gold/dimensions/`: contratos de dimensiones.
- `ddl/gold/facts/`: contratos de hechos.

`ddl_optimization_queue_landing_stg_silver.sql` contiene operaciones de recreación utilizadas en DEV. Debe revisarse antes de ejecutarlo en otro ambiente y nunca debe ejecutarse automáticamente como parte de un job diario.

## NiFi

`orchestration/nifi/dispatch/serialize_route_stop_info.groovy` serializa `RouteStopInfo` como JSON antes de que `ConvertRecord` aplique el contrato Avro.

## Documentación

El contrato dimensional vigente se encuentra en `docs/architecture/modelo_estrella_optimistica.md`. Los fundamentos y decisiones de cada objeto están en `docs/technical_analysis/`.

## Estado de validación

Los archivos Python pueden validarse sintácticamente sin un clúster. La validación funcional completa requiere Spark, Hive Metastore, Iceberg y acceso a las tablas `optimistica` del ambiente correspondiente.
