# Implementación Gold y baseline — Etapa 2

`features.engine.build_gold(spark,cfg,silver,experiment_name)` consume paths Silver
confirmados, escribe splits antes de generar ejemplos y devuelve manifiesto Gold.
El helper puro `replay_examples` permite contrastar fixtures sin Spark. Orden raw,
segmentos, historia causal, label de horizonte fijo y cap determinista implementan
el protocolo propuesto. La cobertura cuenta todas las causas primarias y el cap
por separado. El límite por replay no altera Silver canónico.

Cada replay se materializa en un worker mediante groupByKey; el corpus no se recoge
en el driver. Esto es una implementación pragmática local: una secuencia excepcional
puede consumir memoria y sigue limitada por el presupuesto del decoder. El heap de
selección conserva como máximo el cap; se materializan segmentos del replay.
Los agregados retornados al driver tienen tamaño fijo. Splits son por replay: se
informa la limitación, no se promete generalización entre jugadores/mapas.

`baseline.engine.evaluate_models` ajusta dos LinearRegression de Spark ML con
train solamente, usando regularización e iteraciones de configuración. Persiste
modelos, predicciones comunes y métricas micro/macro para train/validation/test.
Particiones vacías producen error para ampliar la muestra, no reasignación según
resultados. La regresión puede perder frente a referencias triviales.

Gold y modelos usan staging seguido de rename local y manifiesto. No sobrescriben
salidas publicadas; una entrada/configuración distinta cambia fingerprint. Los
consumidores leen paths explícitos. El coordinador mantiene un único job intensivo.
La integridad de Silver y reutilización debe verificarse en el coordinador antes de
invocar Gold; presencia de un path no reemplaza la validación independiente.

Notebook: `notebooks/01_data_engine_results.ipynb`. Variables de entorno requeridas:
`OSU_COACH_CONFIG` y `OSU_COACH_EVALUATION`. Ejecutar desde el repo con su kernel
fijado. Alternativa PNG reproducible:

```bash
.venv/bin/python scripts/ml/create_report.py --config configs/local.toml --evaluation /ruta/configurada/models/fingerprint/evaluation.json
```

La ruta del ejemplo es un parámetro del usuario; ninguna ubicación de hardware
está codificada en la lógica. El reporte contiene figuras acotadas y métricas reales.
No versionar predicciones ni ejemplos con identificadores de fuente. Publicar solo
figuras agregadas y notebook sin datos sensibles, según revisión del Lead.

Estado inicial: código escrito y sintaxis compilada; ejecución Spark y validación
independiente pendientes del smoke/coordinador. Este archivo no afirma entrenamiento
real hasta contar con manifests de ejecuciones confirmadas.

Integración de alcance: el manifiesto Gold conserva el diccionario Silver completo,
incluidos batch_selections y sus asignaciones por fuente. El fingerprint incluye
IDs seleccionados y asignación de batches; no identifica el dataset por paths solos.
Report usa read_silver con ese alcance confirmado. El denominador del corpus se
lee del inventario observado, no se fija en lógica. Los intentos previos al cambio
de decoder conservan su metadata histórica y no se reutilizan como nuevas salidas.
