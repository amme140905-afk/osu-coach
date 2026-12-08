# osu! Coach v0.1 — Data Engine

**Informe técnico definitivo · Entrega universitaria: 8 de diciembre de 2026.**
Autor: amme140905-afk. Repositorio: [osu-coach](https://github.com/amme140905-afk/osu-coach).

## Resumen y problema

Los replays de osu! almacenan trayectorias del cursor y estados de pulsación en un
formato binario comprimido, con intervalos irregulares y eventos especiales.
Analizarlos exige convertir esos registros en tablas tipadas y trazables sin perder
su semántica temporal. El proyecto construye un motor de datos por lotes con Apache
Spark y Parquet, y demuestra su utilidad mediante ingeniería de características,
análisis exploratorio y predicción del movimiento a corto plazo.

La contribución de v0.1 es un recorrido reproducible desde el índice y los OSR hasta
métricas y visualizaciones, con contratos versionados, reanudación y validación
independiente. La predicción del cursor demuestra la infraestructura experimental;
no constituye todavía un diagnóstico de habilidad ni una recomendación de juego.

## Alcance y evidencia disponible

| Alcance | Resultado medido | Estado al cierre |
| --- | --- | --- |
| Corpus original | 31,513,865,549 bytes: **31.51 GB decimales / 29.35 GiB**, 821,359 archivos | Inventariado; **no decodificado completo** |
| Índice completo, Bronze | **381,570 partidas**, 42 columnas fuente; 39 columnas publicadas más versión | Parquet interno disponible y verificado |
| Silver histórico | **1,000 replays**, 11,515,904 eventos raw / 11,512,918 cursor; 0 fallos observados | Auditoría histórica de 26 checks PASS; no se verifica ahora el artefacto externo |
| Experimento definitivo interno | **100 replays**, 1,276,801 eventos raw / 1,276,501 cursor; **100,000 ejemplos Gold** | Datos, modelos, métricas y figuras internos; auditoría de **141 checks PASS** |
| Benchmarks internos | 24/100/1,000 replays × 1/2/4 hilos, **9 casos** | Evidencia y auditoría conservadas; no se repiten al cierre |

El experimento final reutilizó 100 unidades Silver internas ya confirmadas: no
volvió a decodificar esos replays ni amplió la cobertura. Su recorrido registrado
fue de 60.058 s, con cero frames nuevos. El piloto histórico completo de 100 midió
68.998 s y el Silver histórico de 1,000, 119.276 s totales; son ejecuciones con
condiciones diferentes y no se comparan como ensayos controlados.

Las inconsistencias del almacenamiento externo limitaron el escalamiento. Su
recuperación queda pospuesta; la entrega utiliza exclusivamente almacenamiento
interno y resultados auditados. La evidencia histórica externa se conserva como
registro de ejecuciones anteriores, sin afirmar disponibilidad o integridad actual.

## Dataset y adquisición

| Componente | Archivos | Bytes lógicos |
| --- | ---: | ---: |
| Índice CSV | 1 | 180,194,689 |
| Replays OSR | 381,650 | 23,250,796,181 |
| Replays NPY | 381,650 | 6,064,958,980 |
| Beatmaps OSU | 58,058 | 2,017,915,699 |
| **Total** | **821,359** | **31,513,865,549** |

El índice tiene 381,570 hashes de replay únicos. Cada fila resuelve un OSR, un NPY
y un mapa por nombre: `replays/osr/{replayHash}.osr`,
`replays/npy/{replayHash}.npy` y `beatmaps/{beatmapHash}.osu`.
Hay 80 OSR y 80 NPY fuera del índice, cinco mapas no referenciados y dos mapas
vacíos. Existencia de archivo no acredita validez de todo su contenido.

Los NPY no se consumen porque no se verificó la semántica de sus columnas. Los
beatmaps están inventariados; la alineación con hit objects no se implementó.
En Discovery, el replayHash del índice coincide con MD5 del archivo OSR en 24/24
muestras; el hash del header es distinto. SHA-256 de bytes identifica la fuente.

La copia procede de [o!rdr osu standard replay dump, de skihikingkevin en Kaggle](https://www.kaggle.com/datasets/skihikingkevin/ordr-replay-dump),
URL confirmada por el propietario. La API pública declara **CC0: Public Domain**
al cierre; se conserva [metadato de procedencia](data/dataset_source.json).
No se certificó la versión remota exacta de la copia local. La adquisición se
realiza desde Download en la página de Kaggle, extrayendo una sola vez y
configurando rutas separadas: [instrucciones](dataset_acquisition.md).
No se redistribuyen originales, nombres de jugadores ni tablas de telemetría.

## Arquitectura implementada

![Arquitectura del Data Engine](../results/figures/architecture.svg)

La fuente se mantiene inmutable. `ingestion.engine` coordina el CSV y los lotes de
fuentes; `decoding.osr` decodifica sin depender de Spark; `contracts.schemas`
define tipos; `storage.commits` publica archivos y manifests confirmados.
`features.engine` consume Silver y crea Gold; `baseline.engine` ajusta y evalúa
modelos; `analysis.report` y los notebooks producen evidencia agregada.

| Capa | Transformación | Persistencia |
| --- | --- | --- |
| Bronze | Spark CSV, esquema explícito, identidad y conteo del índice; exclusión de playerName, summary y osrReplayUrl | Índice Parquet y manifest SHA-256 |
| Silver | Decoder OSR independiente, adaptador Spark, metadata, eventos raw, anomalías y estado por fuente | Parquet replays/frames, lotes y snapshot de alcance |
| Gold | Split por replay antes de ventanas, segmentos temporales, features y labels a 32 ms | Parquet de splits/ejemplos y configuración |
| Evaluación | Referencias triviales, regresiones X/Y, métricas y comparación común | Modelos Spark ML, predicciones Parquet, JSON y PNG |

El entorno verificado es Python 3.12.3, osrparse 7.0.1, PySpark 3.5.7 y Java 11;
NumPy 1.26.4, Matplotlib 3.9.4 y Jupyter cubren análisis y visualización.
Las versiones se fijan en `requirements-lock.txt`. Spark opera localmente:
`local[2]` en el experimento final, y `local[1]`, `[2]`, `[4]` en benchmarks.
Existe paralelismo de tareas en una máquina; no se ensayó un clúster físico.

## Procesamiento Spark, Parquet y recuperación

Spark ingiere el índice con esquema explícito y transforma lotes de replays sin
recoger todo el corpus en memoria del driver. La decodificación conserva ordinales,
deltas, relojes raw/decoder, inicializadores y RNG. Los inicializadores avanzan el
reloj raw y el RNG no. La secuencia se ordena por ordinal, sin ocultar retrocesos.
No se recortan coordenadas ni se normalizan mods silenciosamente.

Parquet proporciona columnas tipadas y lectura analítica por capas. Los manifests
registran fuentes, versiones, configuración, bytes, archivos, replays, frames,
errores y checksums. Se distinguen unidades nuevas, fallidas y reutilizadas.
Silver definitivo referencia exactamente **36,363,956 bytes** de 100 unidades.
El tamaño histórico de 1,000, **312,834,778 bytes**, corresponde a otro almacenamiento
y disposición de batches; no debe confundirse con las celdas de benchmark.

La identidad combina contenido y semántica de procesamiento. Bronze/Silver escriben
staging, cierran y sincronizan datos y publican commits mediante rename en el mismo
filesystem. Un lock evita trabajos intensivos simultáneos. Solo se reutilizan
commits íntegros compatibles; el snapshot filtra el alcance de fuentes exacto.
Los fallos se registran por fuente sin modificar originales. Gold/modelos también
publican staging mediante rename, con garantía de fsync menos fuerte. No se promete
exactly-once físico ni durabilidad universal ante pérdida de alimentación.

## Ingeniería de características y metodología experimental

Se predice la posición X/Y a **32 ms del reloj grabado** usando tres observaciones
previas dentro de 100 ms. Se corta el segmento ante evento especial, valor no
finito, delta no positivo o separación mayor a 100 ms. El target es exacto o se
interpola entre observaciones posteriores al ancla, con bracket máximo de 50 ms,
sin extrapolación. El label interpolado es una referencia matemática, no una
posición medida físicamente en ese instante.

Las **17 features** son posición X/Y, desplazamientos X/Y, deltas y velocidades
X/Y de dos intervalos anteriores, y cinco bits de pulsación M1/M2/K1/K2/smoke.
No se usan score, accuracy, combo, identidad del jugador ni estadísticas futuras.
No se aplica corrección del reloj por DT/HT ni geometría HR sin una política validada.

Un hash estable asigna replays a train/validation/test antes de formar ventanas.
El reparto configurado 70/15/15 produjo **72/13/15 replays**, equivalentes a
**72,000/13,000/15,000 ejemplos** tras el cap de 1,000 por replay.
Ningún replay cruza particiones. No existe un ID de jugador estable verificado;
por ello no se demuestra generalización entre jugadores o beatmaps desconocidos.

De 1,276,501 eventos cursor, 1,264,628 anchors fueron elegibles antes del cap.
Se seleccionaron 100,000 ejemplos: **9,899 labels exactos y 90,101 interpolados**,
el 7.834% de los eventos cursor. Las exclusiones temporales y por cap quedan
contabilizadas. Se utilizan los mismos example_id para todos los modelos.

Se comparan persistencia, velocidad constante y dos regresiones lineales Spark ML
para X e Y. Ajuste únicamente en train: regularización 0.01, elasticNet 0,
maxIter 30 y solver L-BFGS. Semilla y split se persisten. No se optimizaron
hiperparámetros a partir del conjunto test.

## Métricas definitivas

Test interno: **15,000 ejemplos de 15 replays**. Unidades: coordenadas del replay.
Menor es mejor en todas las columnas. Valores redondeados a seis decimales.

| Modelo | MAE X | MAE Y | Error euclídeo medio | RMSE espacial | p95 distancia | RMSE macro por replay |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Persistencia | 17.072618 | 15.396625 | 25.420814 | 37.042654 | 77.919676 | 36.116916 |
| Velocidad constante | 10.588908 | 9.657934 | 15.923597 | 27.108590 | 52.736377 | 25.563979 |
| Regresión lineal | 9.932031 | 9.098642 | 14.891854 | 22.870902 | 44.917507 | 21.717674 |

RMSE espacial = sqrt(mean((x_pred−x_real)² + (y_pred−y_real)²)). La métrica macro
promedia el RMSE de cada replay. El p95 usa `percentile_approx`, accuracy 10,000;
no se presenta como cuantil exacto. La regresión reduce el error euclídeo test
aproximadamente 41.42% frente a persistencia y 6.48% frente a velocidad constante.
Estas diferencias describen este conjunto; no son una prueba estadística de
superioridad general ni una medida de habilidad del jugador.

![Comparación de modelos en test](../results/figures/models.png)

Fuente numérica: [summary.json](../results/summary.json), consistente con la
evaluación interna auditada. Las cifras públicas son agregadas; los modelos y
predicciones completos se conservan localmente con checksums.

## Resultados visuales y exploratorios

Las figuras describen intervalos irregulares, velocidad, desplazamientos,
anomalías, trayectoria limitada, volumen y cobertura. Permiten comprobar la
necesidad de conservar los deltas reales y separar eventos especiales, así como
el alcance reducido del experimento respecto al corpus.

![Intervalos temporales de cursor](../results/figures/intervals.png)

![Trayectoria acotada de un replay](../results/figures/trajectory.png)

Las once figuras experimentales existentes se conservan en
[results/figures](../results/figures). El diagrama de arquitectura es documentación,
no una nueva visualización experimental. Notebook 01 usa Spark sobre resultados;
notebook 02 revisa agregados y PNG sin Spark, sin fuentes originales y sin entrenar.

## Benchmarks de procesamiento

Nueve celdas internas, selección primer N y una repetición por combinación.
El tiempo Silver incluye selección/hash, decoder, validación y publicación Parquet;
excluye arranque Spark y comparación lógica final.

| Replays | Hilos/particiones | Eventos raw | Tiempo Silver s | Replays/s | Parquet bytes | RSS árbol GiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 24 | 1 | 299,768 | 7.974 | 3.010 | 7,093,029 | 0.853 |
| 24 | 2 | 299,768 | 4.166 | 5.761 | 8,380,525 | 1.291 |
| 24 | 4 | 299,768 | 3.652 | 6.571 | 8,570,950 | 1.771 |
| 100 | 1 | 1,276,801 | 17.284 | 5.786 | 29,658,899 | 0.967 |
| 100 | 2 | 1,276,801 | 15.258 | 6.554 | 36,363,956 | 1.334 |
| 100 | 4 | 1,276,801 | 17.464 | 5.726 | 37,314,860 | 1.816 |
| 1,000 | 1 | 11,515,904 | 169.255 | 5.908 | 258,571,340 | 1.247 |
| 1,000 | 2 | 11,515,904 | 139.971 | 7.144 | 311,310,594 | 1.618 |
| 1,000 | 4 | 11,515,904 | 97.358 | 10.271 | 318,418,421 | 2.081 |

![Benchmarks internos medidos](../results/figures/benchmarks.png)

Para 1,000, cuatro hilos alcanzaron ~1.74× respecto a uno; para 100, dos fueron
más rápidos que cuatro. No hay escalabilidad lineal demostrada. Hilos y particiones
cambian juntos, el orden es fijo, caché/JIT no se controlaron y no se estimó varianza.
RSS suma procesos, puede duplicar páginas compartidas e incluye comparación final.
El benchmark de 24 usa el prefijo del índice, distinto de Discovery 24.

La auditoría previa verificó 450 Parquet / 1,015,682,574 bytes y equivalencia de
conteos y agregados seleccionados entre paralelismos; no constituye comparación
exhaustiva de todas las filas. [Método y evidencia](benchmarks/README.md).
No se extrapola un presupuesto fiable para decodificar el corpus completo.

## Validación y reproducibilidad

La evidencia existente registra **50 pruebas unitarias PASS**, integración
incremental con fallos/reanudación, auditoría E2E interna de **141 checks PASS** y
benchmarks 9/9 con auditoría independiente. Se verificaron conteos, tipos, relojes,
claves, checksums, splits, reconstrucción causal y predicciones de referencia.
Esto acredita sus alcances, no la integridad de todos los originales.

Notebooks ejecutados previamente: 01 Spark, **5 celdas / 0 errores / 11 PNG**;
02 offline, **8 / 0 / 11**. La publicación incluye notebooks fuente y figuras;
la copia ejecutada con resultados detallados permanece local, evitando publicar
identidades o rutas privadas. [Evidencia](../results/notebook_execution.json).

Al cierre se verifica disponibilidad e integridad interna mediante checksums,
consistencia de los agregados y disponibilidad de modelos/figuras:
**34 archivos / 134,659,146 bytes PASS**, dos modelos disponibles y once PNG válidos.
[Evidencia del cierre](validation/final_closure.json). No se vuelve a
entrenar, decodificar ni ejecutar benchmarks. El README distingue revisión offline
de los comandos de reproducción futura, que generan salidas nuevas.

## Conclusiones, limitaciones y trabajo futuro

Se logró convertir fuentes binarias en datos analíticos trazables con Spark y
Parquet, construir un experimento causal y comparar referencias simples con una
regresión reproducible. La mejora observada del modelo y los benchmarks muestran
utilidad del Data Engine dentro de la muestra, conservando evidencia verificable.

Los límites son muestreo por prefijo/cobertura, caps de ejemplos, labels mayormente
interpolados, modo osu! estándar, ausencia de separación por jugador/mapa y ejecución
en una sola máquina. El decoder materializa un replay acotado por worker; un replay
excepcional puede limitar memoria. No se instrumentan todos los bytes físicos de
reintentos. Los problemas de almacenamiento impidieron ampliar con seguridad el
experimento; no invalidan por sí mismos los resultados internos auditados.

Después de la entrega podrá abordarse recuperación del almacenamiento, identificación de la versión
remota exacta del corpus, muestreo más representativo, separación por jugador/mapa,
benchmarks repetidos y alineación de beatmaps. Perfiles longitudinales,
autosupervisión y modelos especializados quedan como objetivos futuros, sin
implementación anticipada. v0.1 no incluye interfaces, APIs ni recomendaciones.
