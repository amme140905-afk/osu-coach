# Arquitectura implementada — Data Engine v0.1

Estado al 2026-12-07: recorridos completos de 24 y100 replays ejecutados con
Spark local, Parquet, Gold, modelos y figuras; Silver de 1,000 ejecutado sin Gold/modelos.
Auditorías independientes:135 checks de 24 y141 checks de 100 PASS;50 pruebas unitarias
PASS. Matriz de benchmarks9/9 PASS y notebook 02 offline ejecutado8 celdas/0 errores/11 PNG.
La recuperación E2E 100 local final completó 60.058 s y auditoría 141 checks PASS.
Notebook 01 Spark completó 5 celdas, 0 errores y 11 PNG: PASS. La entrega
es el 2026-12-08. No se ha procesado el corpus completo.

## Flujo y alcance

```text
$DATASET_ROOT (original inmutable)
  -> Bronze: índice completo, esquema explícito y fuente SHA-256
  -> Silver: OSR -> eventos raw + metadata, errores por fuente
  -> Gold: splits persistidos -> segmentos -> ventanas causales acotadas
  -> persistencia / velocidad constante / regresiones Spark ML X e Y
  -> evaluación, Parquet de predicciones y notebook/PNG
```

Python 3.12.3, osrparse 7.0.1, PySpark 3.5.7, Java 11 y Parquet forman el motor.
NumPy/Matplotlib y herramientas Jupyter sirven para análisis/reproducción; no se
incorporan servicios ni nuevos motores. El smoke verificó Spark SQL, Parquet y
MLlib. setuptools 75.8.0 resuelve la dependencia de distutils al importar ML con
Python 3.12. Es Spark `local[2]`, con pruebas de niveles factibles posteriores;
no es un clúster físico distribuido. Runtime fija `fs.defaultFS=file:///` y aísla
configuración Hadoop/HDFS ajena al proyecto. Hilos BLAS limitados a uno.

Fuera de v0.1: web/API, usuarios, redes profundas, autosupervisión y recomendaciones.
La segmentación Gold es temporal de calidad; no clasifica patrones de juego.

## Capas y módulos

| Capa | Implementado | Límites |
| --- | --- | --- |
| Bronze | Spark CSV con 42 columnas fuente tipadas léxicamente; Parquet de 39 tras excluir summary/playerName/osrReplayUrl, más schema_version; hash completo CSV y conteo en commit | No copia OSR, no guarda nombres ni resúmenes; row_index no es clave de replay |
| Silver | Decoder Python sin Spark preserva todos los eventos raw; adaptador Spark por lotes, esquemas StructType, errores/status y calidad; Parquet replays/frames | Modo 0; mapas/objetos opcionales aún no implementados; NPY no usado |
| Gold | Split por replay persistido antes de ventanas, orden raw, corte de discontinuidades, 17 features y targets a 32 ms, cap determinista por replay | Configuración experimental separada de Silver; sin prometer generalización por jugador/mapa |
| Evaluación | Referencias triviales y dos LinearRegression Spark ML ajustadas solo en train; mismas observaciones, métricas micro/macro y predicciones Parquet | Inferencia a horizonte de reloj grabado; targets interpolados no son muestras físicas |
| Evidencia | Configuración, selección, snapshots, checksums, métricas, figuras y notebook reproducible | Manifiestos completos y ejemplos quedan locales; salida pública agregada |

`ingestion.engine` resuelve fuentes y coordina Bronze/Silver. `decoding.osr` maneja
osrparse y raw sin importar Spark. `contracts.schemas` contiene StructType;
`storage.commits` publica commits. `features.engine` transforma mediante PySpark
RDD agrupado por replay y DataFrames; mantiene una secuencia acotada en cada worker,
no el corpus en driver. `baseline.engine` y `analysis.report` consumen Gold/Silver
confirmados. La principal limitación de memoria sigue siendo un replay excepcional;
el decoder limita bytes fuente, LZMA y salida antes de materializar eventos.

## Semántica de datos

El hash SHA-256 de OSR es replay_id. `source_md5` coincide con replayHash del índice
en 24/24 de Discovery; `header_replay_hash` es otro campo y discrepa en 24/24.
`mods_raw` del header es autoridad; `mods_index` permanece separado. Cuatro máscaras
difieren por bit Nightcore; no se normalizan silenciosamente.

Silver conserva initial_marker, cursor y rng_seed con raw_event_index y
`decoder_event_index` nullable. Los inicializadores contribuyen al reloj raw, RNG
no; `t_decoder_ms` permite contrastar la lista filtrada de osrparse y
`decoder_clock_offset_ms` preserva la diferencia. Int64 se valida antes de escribir;
no ordenar por tiempo para ocultar retrocesos. Coordenadas fuera del playfield y
teclado sin bits de mouse no invalidan el replay. No se recorta ni normaliza DT/HT/HR.
Gold corta ante especial/no finito/dt<=0/gap>100 ms; historia de tres observaciones
hasta 100 ms, label exacto o bracket futuro <=50 ms sin extrapolación. Guarda sus
ordinales y peso. Consultar [contratos](data_contracts.md).

## Incremental, idempotencia y recuperación

Una selección congela índices de fila, rutas relativas, bytes y SHA-256. Silver
reverifica fuente, conserva identidad de versión/semántica y reutiliza solo commits
con checksums Parquet íntegros. Cada fuente se asigna a un único batch del snapshot;
`read_silver` aplica `batch_selections` por IDs y rutas, evita extras de batches
reutilizados y no oculta duplicados con dropDuplicates. Los consumidores no hacen
glob global de todos los runs. Fallos por archivo generan metadata status=error y
cero eventos publicados para esa fuente; no se modifica el original.

Bronze/Silver escriben staging acotado, cierran/fsync Parquet, guardan manifest
mediante JSON temporal + fsync + replace y publican directorio mediante replace en
el mismo filesystem. Un único proceso posee job.lock. La reutilización verifica
checksums y registra resultados efectivos separados de nuevos/reutilizados.
Gold/modelos escriben staging, verifican conteos/checksums y publican con rename;
no ofrecen la misma garantía explícita de fsync de datos que storage.commits.
Una interrupción previa al manifest/rename no produce una vista confirmada.
La prueba de fallos/reinicio e igualdad incremental final corresponde a validación;
no afirmar exactly-once físico ni durabilidad universal frente a pérdida de energía.

Fingerprint Gold incluye parámetros ML, versiones, paths de entrada, IDs seleccionados
y asignaciones de batch. Conserva `silver_scope` completo en Gold y evaluación para
que un notebook reconstruya el alcance exacto. Datos/modelos publicados no se
sobrescriben. Cambios de decoder originan nuevas unidades; los intentos previos
permanecen como evidencia histórica.

## Recursos y configuración

El disco externo NTFS3 tiene aproximadamente 1.52 TB libres y pasó una prueba acotada
de escritura/lectura, fsync y rename. Esto elimina el bloqueo anterior por 4.7 GB
internos. En el corte actual hay unos 14 GB internos libres y 10 GiB de RAM
disponible; cifras variables, comprobadas al iniciar cada job. `configs/local.toml`
centraliza input/output y deriva Bronze/Silver/Gold/tmp/modelos/reportes. Repositorio
y fuente permanecen en su ubicación; temporales Spark/salidas usan disco externo.
Reservas: 3 GiB internos y 20 GiB externos. No borrar ni formatear para ganar espacio.

El piloto de 24 confirma 244,711 eventos raw (244,639 cursor), 1,371,241 bytes OSR y
7,016,445 bytes Parquet Silver en 8.474 s. Gold selecciona 24,000 de 242,095 anchors
válidos antes del cap; recorrido completo medido 31.316 s en esa ejecución. No son
benchmarks repetidos ni extrapolación segura a corpus. El full es físicamente más
plausible con el nuevo disco, pero tiempo, expansión y cobertura aún no se han medido.

## Dependencias y siguiente puerta

Decoder/contratos -> Silver validado -> split/Gold -> entrenamiento/evaluación ->
notebook -> benchmarks. Los recorridos completos de 24/100 y Silver de 1,000 ya
están ejecutados. La auditoría independiente de 100 pasó 141 checks sobre datos,
Gold/splits/predicciones; recuperación e incremental pasaron integración sintética.
Los50 unitarios PASS incluyen configuración y protección de scratch.

La matriz24/100/1,000 × local[1]/[2]/[4] completó 9/9 casos con una repetición por
celda, entradas fijas y controles lógicos. [Benchmarks](benchmarks/README.md):
450 Parquet/1,015,682,574 bytes auditados independientemente. Caché probablemente
caliente, orden fijo y JIT; hilos/particiones cambian juntos. Tiempo Silver excluye
startup/comparación final; RSS incluye comparación y puede duplicar páginas.

El benchmark usa destino temporal interno, distinto de producción externa NTFS.
Runtime mantiene LocalFileSystem sin sidecars CRC, SHA-256 y scratch interno
opcional. Los bloqueos NTFS también afectaron JSON/PNG:la mitigación no resuelve
el volumen general. La recuperación E2E 100 local reutilizó 100/100 unidades Silver del benchmark, sin
frames nuevos, para crear artefactos finales independientes:completada y auditada
141 checks PASS. No equivale a resolver el volumen NTFS.

No se auditó Gold/modelos de 1,000 porque no se generaron. No generar Gold sobre todo
Silver por obligación. Mapas/hit objects son secundarios. Ver
[decisiones](decisions.md),[plan](implementation-plan.md) y
[informe técnico](technical_report.md). Repositorio público creado:
[amme140905-afk/osu-coach](https://github.com/amme140905-afk/osu-coach);
código publicado con CI verificada; evidencia final consolidada.

## Estado de almacenamiento: mitigación parcial

Se observaron bloqueos NTFS también al leer JSON/PNG pequeños, después de desactivar
CRC. Scratch interno evita shuffle externo, pero no resuelve la disponibilidad del
volumen. Las salidas externas 24/100/1,000 siguen como evidencia histórica auditada.
Tras benchmarks se completó E2E 100 local reutilizando Silver n100-p2-r0:60.058 s,
100unidades/36,363,956 bytes Silver,100,000 ejemplos Gold y modelos con métricas
iguales al histórico dentro de 1e-11. La [auditoría final](validation/delivery100_audit.json)
pasó 141 checks. Original intacto; notebook 01 Spark PASS 5 celdas/0 errores/11 PNG.

Auditoría adicional: Silver 1,000 pasó 26 checks independientes
([evidencia](validation/stage2_1000_audit.json)); no incluye Gold/modelos porque
no se generaron para ese alcance. La integración reforzada pasó en 15.111 s.

Notebooks verificados: 01 Spark, 5 celdas/0 errores/11 PNG; 02 offline, 8 celdas/0 errores/11 PNG.
Evidencia: [notebook_execution.json](../results/notebook_execution.json).
El video de exposición lo graba el autor del proyecto y queda fuera de esta entrega de software.
