# Código legado de Sebas

Esta carpeta conserva la implementación anterior únicamente como referencia histórica.

## Estado

- No es la fuente oficial del proyecto.
- No debe incluirse en despliegues nuevos.
- Puede contener nombres de tablas, contratos y mapeos que ya no coinciden con Silver y Gold vigentes.
- `SP_DIM_PRODUCT_optimistica.py`, `SP_DIM_TERMINAL_optimistica.py` y
  `SP_DIM_VEHICLE_optimistica.py` contienen sentencias SQL pegadas después del
  código y no son módulos Python ejecutables completos.

Las implementaciones oficiales están en `pipelines/` y `gold/` desde la raíz del proyecto.
