# osu! Coach v0.1 — Data Engine

Informe técnico preliminar para la entrega del 8 de diciembre de 2026.
Corte de evidencia: recorridos completos de 24 y 100 replays y Silver de 1,000,
ejecutados el 7 de diciembre. Auditoría independiente de 100: 141 checks PASS;
50 pruebas unitarias PASS. Benchmarks 9/9 PASS; notebook 02 offline8 celdas/0 errores/11 PNG;
recuperación E2E 100 local final completada y auditada 141 checks PASS;
notebook 01 Spark PASS 5 celdas/0 errores/11 PNG;
no se presenta el corpus como procesado.

## Problema y objetivo

Los replays de osu! contienen trayectorias irregulares y estados de pulsación,
comprimidos en un formato binario. Para estudiar rendimiento se necesita convertirlos
en datos tipados, trazables y analizables, preservando anomalías y semántica temporal.
v0.1 construye ingesta/procesamiento batch real con Apache Spark, Parquet, análisis,
predicción simple del cursor, evaluación y visualización reproducible.

No implementa interfaces, APIs, usuarios, redes profundas ni recomendaciones.
La predicción de cursor es un baseline de infraestructura y evaluación; no equivale
a diagnóstico de habilidad. La arquitectura permite extensiones futuras mediante
esquemas/versiones y linaje sin implementarlas anticipadamente.

## Datos inspeccionados

El inventario completo registra 381,650 OSR, otros tantos NPY y 58,058 OSU.
El índice CSV tiene 381,570 filas únicas y 42 columnas. Todas resuelven nombres de
OSR/NPY/OSU; existen 80 OSR y 80 NPY sin índice, cinco mapas no referenciados y dos
mapas vacíos. Presencia no demuestra validez de contenido. Los NPY no se usan:
la semántica de sus cinco columnas no ha sido verificada.

La muestra Discovery de 24 se eligió por primeras apariciones de máscaras distintas
de mods. Es una muestra intencional de cobertura, no aleatoria ni representativa.
El hash replayHash del índice coincide con MD5 de bytes OSR24/24; el hash del header
es distinto. El SHA-256 del archivo identifica contenido. Las discrepancias de mods
y los mapas se conservan explícitos; no se inventan asociaciones.

## Arquitectura y herramientas

```text
$DATASET_ROOT -> Spark Bronze -> decoder OSR + Spark Silver
             -> splits + Gold -> Spark ML -> métricas + notebook/PNG
                         $OUTPUT_ROOT mantiene salidas y temporales
```

Fuente original de solo lectura, repo separado y configuración central de rutas.
Motor: Python 3.12.3, osrparse 7.0.1, PySpark 3.5.7 y Java 11; salidas Parquet.
NumPy 1.26.4, Matplotlib 3.9.4 y Jupyter producen las visualizaciones reproducibles.
El entorno fija dependencias y requiere setuptools 75.8.0 para compatibilidad ML
con Python 3.12. Se verificó smoke de Spark SQL, lectura/escritura Parquet y MLlib.

Spark opera en modo local[2] en este piloto; distribuye tareas entre procesos de una
misma máquina, no sobre un clúster físico. El disco externo NTFS3 ofrece alrededor
de 1.52 TB libres y superó prueba acotada de escritura/lectura, fsync y rename.
Esto resuelve el bloqueo de almacenamiento inicial; no demuestra el coste del full.
Reservas mínimas: 3 GiB internos y 20 GiB externos. Un lock impide jobs intensivos
concurrentes y spark.local.dir se ubica en el destino configurado.

Bronze ingiere el índice completo con esquema explícito; publica 39 columnas fuente
más schema_version, excluyendo playerName, summary y osrReplayUrl. El CSV conserva
sus 42 columnas intactas y SHA-256 en manifest. Silver publica metadata replay y todos
los eventos raw mediante StructType versionado; los errores se aíslan por fuente.
Gold contiene experimentos causales limitados, separados de Silver canónico.

## Correctitud temporal y calidad

osrparse elimina hasta dos inicializadores y un RNG final. El decoder complementa
su salida con raw preservado: ordinal, clase de evento, delta, ambos relojes y offset.
Los inicializadores avanzan el reloj raw; RNG no. Los offsets omitidos llegan a
34,798 ms en Discovery. La secuencia se ordena por ordinal, no por timestamp.

Deltas negativos/cero, coordenadas extremas y teclas sin mousebit existen en datos
que decodifican. Se conservan con flags: no recortar coordenadas ni imponer que K1/K2
incluyan M1/M2. Los enteros fuera de rango fallan de forma explícita. No se normaliza
el reloj por DT/HT ni la geometría HR sin una política adicional verificada.

Los lotes escriben staging y publican manifests con checksums; los consumidores usan
asignaciones explícitas por batch y fuente. Un batch reutilizado puede contener
extras: read_silver filtra el alcance exacto. Se separan archivos nuevos, reutilizados,
fallidos, eventos efectivos y bytes. Los bytes físicos de todos los retries y peak
RSS no están instrumentados todavía; no se reportan como cero.

## Experimento predictivo

Objetivo: posición x/y a 32 ms del reloj grabado. Historia de tres observaciones dentro
de 100 ms; corte de segmento ante especial/no finito/dt<=0/gap>100 ms. Target exacto o
interpolación entre observaciones estrictamente posteriores al ancla, bracket<=50 ms,
sin extrapolación. El label interpolado define una trayectoria de referencia, no una
medición física intermedia. Se preservan ambos ordinales y el peso del bracket.

Las 17 features son x/y, dos desplazamientos/deltas/velocidades anteriores y cinco
bits de estado de input. No usan score, accuracy, combo, jugador ni estadísticas
futuras del replay. Split 70/15/15 por hash estable de replay_id, persistido antes de
ventanas; una unidad no cruza particiones. No se estableció un ID de jugador estable:
la evaluación no demuestra generalización entre jugadores o mapas nuevos.

Se comparan persistencia, velocidad constante y dos regresiones lineales Spark ML
(X/Y), ajustadas solo en train. Configuración fija: regularización 0.01,
elasticNet 0, maxIter 30 y solver L-BFGS. El cap determinista conserva como máximo
1,000 ejemplos por replay. No se seleccionaron hiperparámetros según test.

## Resultados reales del piloto 24

Evidencia local: `$OUTPUT_ROOT/control/latest_run.json`, snapshot Silver, manifest
Gold y evaluation.json; el notebook consume esas referencias y conserva el alcance.

| Medida | Resultado |
| --- | ---: |
| Replays correctos / fallidos | 24 / 0 |
| Bytes fuente OSR | 1,371,241 |
| Eventos raw / cursor | 244,711 / 244,639 |
| Parquet Silver | 7,016,445 bytes |
| Tiempo Silver | 8.474 s |
| Anchors elegibles antes del cap | 242,095 |
| Ejemplos seleccionados | 24,000 |
| Train / validation / test | 18,000 / 2,000 / 4,000 |
| Labels exactos / interpolados seleccionados | 1,919 / 22,081 |
| Tiempo recorrido con figuras | 31.316 s |

Cobertura seleccionada: 9.810% de eventos cursor, principalmente por cap experimental.
Antes del cap, 2,544 candidatos quedan excluidos por historia/tiempo/target.
Gold comprende 24 de 381,650 OSR inventariados (0.00629%); el índice completo sí fue
ingerido. No confundir ingesta del índice con decodificación del corpus.

Métricas test, 4,000 ejemplos de 4 replays, unidades de coordenada del replay:

| Modelo | MAE X | MAE Y | Error euclídeo medio | RMSE espacial | p95 distancia | RMSE macro |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Persistencia | 23.211 | 23.919 | 37.008 | 54.499 | 121.714 | 51.029 |
| Velocidad constante | 16.572 | 17.496 | 26.830 | 44.224 | 93.550 | 39.811 |
| Regresión lineal | 14.061 | 14.920 | 22.793 | 34.715 | 78.937 | 31.653 |

RMSE espacial=sqrt(mean(dx²+dy²)). Macro promedia métricas calculadas por replay;
p95 global usa percentile_approx de Spark con accuracy 10,000. Los tres modelos
comparten example_id. El error euclídeo validation es 11.756 para velocidad constante
y 12.046 para regresión: el orden no es uniforme entre particiones. La mejora test
observada no se extrapola a otras muestras ni garantiza superioridad del modelo.

Se generaron diez figuras: intervalos raw/cursor válidos, velocidad, desplazamiento,
calidad, trayectoria acotada, comparación de modelos, cobertura y volúmenes.
El notebook usa Spark para agregados; recoge solo bins, métricas pequeñas y una
trayectoria limitada. No exporta nombres ni presenta un dashboard web.

## Validación, rendimiento y limitaciones

La suite registra50 pruebas unitarias PASS. El lector independiente y las auditorías
contrastaron decoder, integridad, causalidad, splits y métricas de 24/100:135/141 checks
PASS respectivamente. La integración sintética verificó reutilización, ausencia de
duplicados, fallo antes del commit y recuperación. Evidencia:
[auditoría 100](validation/stage2_100_audit.json) e
[integración incremental](validation/incremental_integration.json).
Estas verificaciones acreditan su alcance, no todo el corpus ni Gold de 1,000.

Los 31.316 s de 24 y68.998 s de 100 son observaciones de recorrido, no benchmarks
repetidos ni escalabilidad demostrada. El prefijo reproducible de 100 completó
100 correctos/0 fallos,1,276,801 eventos raw y1,276,501 cursor;88 nuevos y12 reutilizados.
Silver tardó 17.485 s y referenció 38,737,133 bytes Parquet, correspondientes a 112
unidades almacenadas en batches compartidos, filtradas a 100 en el snapshot.
Gold produjo 100,000 ejemplos:72,000 train/13,000 validation/15,000 test, con 72/13/15 replays.

| Modelo, test100 | Error euclídeo medio | RMSE espacial | p95 |
| --- | ---: | ---: | ---: |
| Persistencia | 25.420814 | 37.042654 | 77.919676 |
| Velocidad constante | 15.923597 | 27.108590 | 52.736377 |
| Regresión lineal | 14.891854 | 22.870902 | 44.917507 |

Silver de 1,000 confirmó 1,000 correctos/0 fallos,11,515,904 raw y11,512,918 cursor;
888 nuevos/112 reutilizados. Midió 61,703,929 bytes fuente seleccionados,
54,111,085 bytes fuente nuevos y 312,834,778 bytes Parquet referenciado. Silver tardó
116.164 s (119.276 s totales),7.644 nuevos replays/s y87,362 nuevos frames/s.
No se creó Gold ni se entrenaron modelos sobre1,000. La cobertura Silver observada
es 1,000/381,650=0.2620%; el índice completo sí fue ingerido.

Un bloqueo posterior de I/O NTFS afectó shuffle/auditoría y persistió incluso al
leer JSON/PNG pequeños. El runtime mantiene LocalFileSystem Hadoop compatible con
carga de modelos, desactiva sidecars CRC y conserva SHA-256 de commits; scratch
interno opcional evita usar ese volumen para shuffle. Estas medidas son una
mitigación parcial, no una resolución del almacenamiento externo general.
La auditoría externa de 100 se completó:141 checks PASS. Las salidas externas 24/100
y Silver 1,000 conservan evidencia histórica; no se borran ni se reescriben.

Los benchmarks usan destino temporal local acotado y reservas, distinto de la
producción externa. Después se prepara un E2E local de 100 reutilizando Silver del
caso n100-p2-r0, para disponer de modelos/figuras/notebook de entrega independientes
del volumen bloqueado. Se observaron unos 13 GB internos libres y se prevén unos
150 MB nuevos como presupuesto previo. El recorrido final local ya completó
60.058 s, reutilizó 100/100 unidades Silver y generó cero frames nuevos; su auditoría
independiente pasó 141 checks. Los36,363,956 bytes Silver pertenecen a100unidades
exactas, distintos del histórico externo con batches compartidos.
El dataset original permanece intacto. Cada nueva salida debe conservar snapshot,
checksums, alcance y configuración reales. Consultar
[ADR0008](decisions/0008-storage-workaround.md).

La matriz comparativa completó 9/9 casos y su auditoría independiente PASS. El
recorrido local final completó ejecución y auditoría. No estimar el coste del corpus
completo a partir de un lote sesgado.

Limitaciones: modo 0, split por replay, labels mayoritariamente interpolados, muestra
intencional, caps de ejemplos/bytes y memoria de un replay por worker. No se han
implementado beatmap objects/alineación completa; esa rama es secundaria. La licencia
y redistribución del dataset deben documentarse antes de publicar datos originales;
el repositorio entrega código, contratos y evidencia agregada, no el dataset.

## Reproducibilidad y entrega

Crear entorno fijado con requirements-lock.txt, Java 11 y configuración local con
rutas disjuntas. Ejemplo sin rutas específicas de una computadora:

```bash
.venv/bin/python scripts/smoke_spark.py --config "$CONFIG_PATH"
.venv/bin/python scripts/run_pipeline.py --config "$CONFIG_PATH" --selection discovery --size 24 --experiment discovery24 --threads 2
```

Para análisis, fijar OSU_COACH_CONFIG y OSU_COACH_EVALUATION y ejecutar
notebooks/01_data_engine_results.ipynb con el kernel del entorno. El README mantiene
los comandos definitivos de pruebas/auditoría/benchmarks y la publicación de entrega.
Repositorio público creado: [amme140905-afk/osu-coach](https://github.com/amme140905-afk/osu-coach).
Código, informe, notebooks y figuras forman la entrega de software. El video de
exposición lo graba el autor y queda fuera del paquete. Notebook 01 Spark: 5 celdas,
0 errores y 11 PNG; notebook 02 offline: 8 celdas, 0 errores y 11 PNG.

## Benchmark Silver final: 9 casos

La [tabla completa](benchmarks/README.md) y [JSON agregado](benchmarks/results.json)
registran 24/100/1,000 × 1/2/4, una repetición. Para 1,000: 169.255/139.971/97.358 s,
5.908/7.144/10.271 replays/s y 258,571,340/311,310,594/318,418,421 bytes Parquet.
La auditoría independiente contrastó 9 celdas,450 archivos y 1,015,682,574 bytes en 0.85 s.
Igualdad lógica usa conteos, dt_sum y suma xxhash64 independiente del orden; no es
prueba criptográfica de igualdad completa de filas.

Caché de fuente probablemente caliente, orden fijo y JIT, no controlados; una repetición
no estima varianza. Hilos y particiones varían juntos. El tiempo abarca Silver y
excluye startup/comparación final; RSS sí incluye comparación y puede duplicar
páginas compartidas al sumar procesos. Benchmark local interno no es comparación
controlada con producción externa. Para 100, dos hilos fueron más rápidos que cuatro.

Escalar los tiempos de 1,000 por 381.65 sugiere 10.3–17.9 h y ~111 GiB de Silver a 2 hilos;
primer N es sesgado y no incluye todo coste de recuperación/etapas. Es una
extrapolación orientativa, no autorización ni obligación de full.

Auditoría adicional: Silver 1,000 pasó 26 checks independientes
([evidencia](validation/stage2_1000_audit.json)); no incluye Gold/modelos porque
no se generaron para ese alcance. La integración reforzada pasó en 15.111 s.

## Recuperación local final auditada

E2E 100 local completó 60.0582365 s con100/100 Silver reutilizados y cero frames nuevos.
Silver contiene 36,363,956 bytes de 100 unidades; Gold conserva100,000 ejemplos y
72/13/15 replays en train/validation/test. La predicción/evaluación coincide con el
histórico dentro de 1e-11; error euclídeo test de regresión 14.891854269147.
[delivery100_audit.json](validation/delivery100_audit.json) registra141 checks PASS.
No se declara resuelto el volumen NTFS:esta recuperación evita depender de él.

Ejecutor de notebook Spark reproducible (ejecución final PASS):

```bash
.venv/bin/python scripts/execute_notebook.py --config "$CONFIG_PATH" --evaluation "$EVALUATION_JSON" --output "$OUTPUT_NOTEBOOK"
```

No sobrescribe el notebook de evidencia ni escribe dentro del dataset original.
El notebook 02 offline ya ejecutado es una evidencia distinta del notebook 01 Spark.

Notebooks verificados: 01 Spark, 5 celdas/0 errores/11 PNG; 02 offline, 8 celdas/0 errores/11 PNG.
Evidencia: [notebook_execution.json](../results/notebook_execution.json).
El video de exposición lo graba el autor del proyecto y queda fuera de esta entrega de software.
