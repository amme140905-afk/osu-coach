# Dataset Discovery y viabilidad — Etapa 1

Fecha: 2026-12-07, America/Mexico_City. Entrega universitaria: 2026-12-08;
hora exacta no proporcionada. Fuente inspeccionada: `$DATASET_ROOT`.
Los archivos originales no se modificaron ni se eliminaron. Estado: **Etapa 1 completada; viable condicionado para piloto acotado, full no
habilitado con el espacio actual**. Inventario/muestra, validación y diseño ML
consolidados; no se afirma integridad completa de toda la población.
No se ha construido el pipeline definitivo, iniciado Spark ni entrenado modelos.

## Inventario medido

| Directorio / archivo | Archivos | Bytes lógicos | GiB |
| --- | ---: | ---: | ---: |
| `.` | 1 | 180,194,689 | 0.168 |
| `beatmaps` | 58,058 | 2,017,915,699 | 1.879 |
| `replays/osr` | 381,650 | 23,250,796,181 | 21.654 |
| `replays/npy` | 381,650 | 6,064,958,980 | 5.648 |
| **Total** | **821,359** | **31,513,865,549** | **29.350** |

Los bytes son tamaños lógicos de archivos, no espacio físico asignado ni bytes
leídos de todos los contenidos. El inventario recorrió metadatos y el CSV en
streaming en 68.2 s; no decodificó todo el dataset. La población
es mucho mayor que la muestra auditada, por lo que conteos no prueban integridad.

## Índice y resolución de fuentes

`index.csv` tiene **381,570 filas y 42 columnas**, primera cabecera vacía. Cada fila
resuelve por existencia estas rutas relativas, preservando los hashes como strings:

```text
replays/osr/{replayHash}.osr
replays/npy/{replayHash}.npy
beatmaps/{beatmapHash}.osu
```

Las 381,570 filas tienen OSR, NPY y mapa presentes. La reproducción del inventario confirmó 381,570 replayHash únicos, cero duplicados
y cero filas CSV con campos extra/faltantes. Hay **80 OSR y 80 NPY no indexados**,
además de **5 mapas no referenciados** entre 58,058 presentes; el índice referencia
58,053 hashes de mapa únicos. Son diferencias por nombre/clave, no pruebas de
corrupción; conservar archivos sin referencia para una política posterior. La columna sin nombre no es identificador
único: rango observado 0..139170 en más filas que ese rango. No usarla como clave.

El esquema completo (42 columnas, tipos observados/nulos y tipos contractuales)
está en [data_contracts.md](data_contracts.md); los rangos completos están en
[data/discovery_inventory.json](data/discovery_inventory.json). Los tipos inferidos
son léxicos: hashes, nombres e IDs no se convierten automáticamente a numéricos.
`playerName` tiene seis vacíos; identidades del índice no son un ID estable verificado.
No se publican nombres ni filas crudas del índice en este informe.

Se observaron extremos sospechosos: score 4294967295, ciertos conteos 65535,
MaxCombo de mapa negativo y BPM hasta aproximadamente 6e304. Pueden ser sentinelas,
errores o valores derivados; no se determina la causa con el índice solo. Índice de
rendimiento y columnas beatmapPlay no entran como features causales por defecto.
No se descargó ninguna URL de `osrReplayUrl`.

## Beatmaps y NPY

Hay 58,058 OSU; **dos tienen tamaño cero**, y existe
un máximo de 17,894,535 bytes. Presencia no equivale a parseo válido. La muestra
OSR cotejó su beatmapHash con la cabecera y el MD5 de bytes del OSU en 24/24 casos.
No se verificaron todos los hashes ni se parsearon todos los objetos/timing points.

Dos cabeceras NPY extremas, sin `numpy.load` ni pickle, muestran float32 little
endian, orden C, shapes (0,5) y (18036,5). La semántica de las cinco columnas no está
documentada ni validada. No sustituyen al OSR ni se consideran ground truth. La
existencia de NPY vacío exige tratar datos auxiliares vacíos explícitamente.

## Decodificación acotada con osrparse

Se instaló solo `osrparse==7.0.1` en `.venv`, con Python 3.12.3. La muestra selecciona
las primeras filas que representan 24 combinaciones de mods del índice; es cobertura
deliberada de variantes, **no muestra aleatoria ni estimación poblacional**. Los
resultados están en [data/decoded_sample.json](data/decoded_sample.json).

| Medida de muestra | Resultado |
| --- | ---: |
| OSR intentados / decodificados | 24 / 24 |
| Bytes de entrada OSR | 1,371,241 |
| Bytes de mapas efectivamente leídos | 834,895 |
| Texto de eventos descomprimido | 5,514,575 bytes |
| Frames entregados por osrparse | 244,639 |
| Modo observado | 0 (osu!standard), 24/24 |
| Versiones de cliente observadas | 20221104 y 20220424 |
| dt mediana / p95 | 16 ms / 26 ms |
| dt mínimo / máximo | -34,795 ms / 34,628 ms |
| dt negativos / cero | 23 / 361 |
| Frames fuera de 512 x 384 | 2,831 |
| Coordenadas no finitas | 0 en esta muestra |
| Tiempo decode + auditoría final | 2.38 s (sin garantía de benchmark) |

Los bytes OSR y mapas se registran separados; bytes leídos del CSV y I/O físico
total no se midieron. SHA-256 de 24 fuentes permite contrastar reproducción sin
publicar nombres ni copiar OSR. El reloj mide auditoría local, no benchmark Spark.
No se persistieron 244,639 filas de frames: se conservaron estadísticas, eventos
iniciales y trazas mínimas por fila del índice para reproducir la comprobación.

### Contradicciones resueltas por contenido

- `replayHash` índice coincide con **MD5 del archivo OSR** en 24/24 y con el hash
  interno `replay.replay_hash` en 0/24. Son campos distintos, no un error de join.
  Mantener además SHA-256 de bytes como identidad de integridad/procedencia.
- `beatmapHash` índice, hash del mapa en cabecera OSR y MD5 de bytes OSU coinciden
  en 24/24. El match debe volver a comprobarse por fuente durante el pipeline.
- Mods índice/cabecera difieren en 4/24. Las diferencias observadas agregan el bit
  Nightcore (512) en cabecera; conservar valores originales y discrepancy flag,
  sin asumir normalización correcta del índice ni clasificar el OSR como corrupto.
- `osrparse` elimina dos eventos iniciales (256,-500) y separa la semilla RNG final
  (-12345). Se pierden offsets de hasta **34,798 ms** si se usa solo cumsum de su
  lista de frames. Conservar eventos/índices y acumulado raw previo al filtrado.
- Deltas negativos/cero y coordenadas fuera del rectángulo existen en contenidos
  válidamente decodificados. No recortar, reordenar ni derivar velocidades con dt<=0.
  Las ventanas causales no cruzan discontinuidades; los relojes de mods no se
  consideran normalizados ni alineados al OSU por esta inspección.

## Recursos y presupuesto de almacenamiento

CPU Intel Core 5 210 H, 12 procesadores lógicos; RAM total 15.22 GiB y disponible
aproximadamente 6.4–6.6 GiB durante la inspección, con swap ya en uso. Python 3.12.3;
Java 11.0.32.1 instalado. No se hallaron PySpark, NumPy, pandas ni PyArrow en el Python
base. osrparse está disponible únicamente en el entorno virtual de Discovery.
Aproximadamente **4.72 GB / 4.40 GiB libres** en el filesystem de fuente y repo.
Son mediciones puntuales; verificar de nuevo antes de cualquier ejecución.

La muestra produce 9,785,560 bytes en una representación hipotética de 40 bytes por
frame (7.136 x los bytes OSR), sin metadatos, features ni staging. Aplicar esa razón a
23.25 GB de OSR da **165.9 GB (~154.5 GiB)**, una proyección sesgada que solo indica
orden de magnitud. No es una predicción de tamaño Parquet ni límite superior/inferior.
La compresión zlib exploratoria omite dt y no equivale a Parquet. Aún no hay tamaño
Parquet medido, ni presupuesto demostrado para Silver+Gold+staging del dataset completo.

**Dictamen consolidado:** el recorrido de extremo a extremo en muestra es viable de
forma condicionada a smoke Spark/Parquet y presupuesto conservador; el procesamiento
completo no tiene viabilidad de almacenamiento demostrada y no debe iniciarse en el
espacio actual. No se borra fuente ni se intenta compensar almacenando todo en RAM.

Spark 3.5.7 es candidato por soporte documentado de Java 11/Python 3.8+; Spark 4 requiere
Java 17+. Ninguno se instaló ni se probó. No se cambia JDK ni stack durante Discovery.
La compatibilidad real y el roundtrip Parquet quedan como primer smoke posterior.
Fuentes: [Spark 3.5.7](https://spark.apache.org/docs/3.5.7/),
[Spark 4.0.1](https://spark.apache.org/docs/4.0.1/).

## Validación independiente y casos extremos

Validation reprodujo el inventario actualizado en 77.74 s: mismo algoritmo de Data,
por tanto reproducción de conteos, no un segundo algoritmo independiente. Separadamente
implementó un lector OSR stdlib acotado y cotejó 5 replays de la muestra con cabecera,
payload raw, osrparse y mapas: **45 checks de integridad/decoder PASS**;4 checks de
metadata PASS y 1 discrepancia Nightcore. No confundir el aviso del índice con corrupción.

También auditó los OSR mínimo/máximo (268 y 2,030,997 bytes), añadiendo dos casos al
conjunto de 24; los cinco contrastados no son cinco fuentes nuevas. Ambos extremos
decodifican: el mínimo 51 frames con coordenadas cercanas a 14,465/14,413; el máximo
613,900 frames con 223,524 dt 0 y 178,721 máscaras de teclado sin mousebit correspondiente.
No imponer validación de corrupción por masks 4/8/20/24; preservar bits y marcar
observaciones. La versión del cliente del OSR máximo es 20220306, ampliando las
versiones observadas fuera de la muestra principal. Se conservaron SHA256 de 7 fuentes
en la evidencia Validation; no se suman como 7 fuentes nuevas porque 5 se solapan.

La suite automatizada ejecutada por Validation y repetida por Lead pasa **15/15**
pruebas: truncados, LZMA inválido/límites, markers/RNG, reloj, keys, no finitos y
separación del timestamp de cabecera. Ver [informe completo](validation/stage1_validation.md).
Pruebas Spark/Parquet, idempotencia del pipeline y cobertura Gold siguen pendientes.

## Diseño ML resultante

[trajectory_design.md](ml/trajectory_design.md) define estados de botones por bit y
transiciones solo dentro de segmentos con previo conocido; no son hits ni clicks
físicos inferidos. Representación irregular con rawordinal, reloj raw y quality flags.
Propuesta inicial: horizonte 32 ms de reloj grabado, historia 3 observaciones/<=100 ms,
cortar discontinuidades dt<=0 o gap>100 ms, bracket label<=50 ms posterior al ancla y
sin extrapolar. Son parámetros de diseño, sin cobertura ni errores medidos aún.

Persistencia, velocidad constante y dos regresiones lineales Spark ML comparadas
sobre idénticos ejemplos; split 70/15/15 por grupo fiable de jugador si se verifica
identidad, fallback explícito por replay. Separar antes de ventanas; deduplicar
fuentes; reportar mapas compartidos. Performance/NPY/identidades no son features.
Métricas micro y macro por replay, error euclídeo, RMSE espacial,p95 y cobertura.
No se entrenó ni se calculó el dataset Gold durante esta etapa.

## Reproducción y presupuesto de lectura

Desde la raíz del repositorio, ejecutar secuencialmente:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install --no-cache-dir -r requirements-discovery.txt
python3 scripts/data/discover_dataset.py --root $DATASET_ROOT --output docs/data/discovery_inventory.json
.venv/bin/python scripts/data/decode_sample.py --root $DATASET_ROOT --inventory docs/data/discovery_inventory.json --output docs/data/decoded_sample.json
python3 scripts/validation/audit_discovery.py --root $DATASET_ROOT --sample-report docs/data/decoded_sample.json --output docs/validation/sample_audit.json
.venv/bin/python scripts/validation/audit_extrema.py --root $DATASET_ROOT --output docs/validation/extrema_audit.json
.venv/bin/python -m unittest discover -s tests/unit -v
python3 scripts/validate_scaffold.py
```

El inventario final reproducido en esta entrega está en
[validation/independent_inventory.json](validation/independent_inventory.json);
[data/discovery_inventory.json](data/discovery_inventory.json) conserva la primera
medición sin los contadores nuevos. Reejecutar el script actual genera el esquema
ampliado; ambos coinciden en filas, archivos y bytes, y deben conservar su procedencia.
La muestra limita 24 OSR/16 MiB acumulados, 32 MiB texto por archivo y LZMA 64 MiB de memoria;
mapas se hashean en streaming con límite 32 MiB por archivo. Validation limita cada
OSR a 2 MiB fuente/16 MiB texto. Memoria pico de procesos no se midió; no confundir
límites individuales con un presupuesto total ni contar bytes descomprimidos como
bytes de almacenamiento ya publicados. No hubo Spark, Parquet ni benchmarks aún.

## Decisión y pasos posteriores

El primer trabajo posterior es smoke sintético Spark 3.5.7/Java 11/Parquet y presupuesto
de piloto local[1]; después decoder/Silver, recuperación, Gold/EDA, baseline de
muestra autorizado y benchmarks. **El full queda condicionado a espacio suficiente
medido con Parquet real**, sin eliminar fuentes. La proyección sesgada no permite
calcular cuántos GB extra exactos harán falta ni predecir duración total.
La entrega académica puede demostrar un recorrido y escala acotados, pero su
suficiencia depende de la rúbrica que aún no se ha proporcionado; no afirmar full.

- [Arquitectura Bronze/Silver/Gold](architecture.md).
- [Contratos completos](data_contracts.md) y [decisiones](decisions.md).
- [Plan definitivo por prioridades/dependencias](implementation-plan.md).
- Coordinación y restricciones de Etapa 1 (documentación local omitida).
- [Validación independiente](validation.md) y [hallazgos Data](data/discovery_findings.md).

Fuentes de semántica: [formato OSR oficial](https://osu.ppy.sh/wiki/en/Client/File_formats/osr_%28file_format%29),
[osrparse](https://github.com/kszlim/osu-replay-parser). Las afirmaciones de presencia,
conteos y muestra se basan en mediciones locales, no en estas fuentes externas.
No se verificó íntegramente el contenido del corpus, ni semántica NPY, licencia de
origen, alineación OSU/mods, estabilidad de identidad de jugador ni recursos para full.
