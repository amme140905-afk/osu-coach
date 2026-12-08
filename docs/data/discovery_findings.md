# Evidencia Data Engineer — discovery v0.1

Inspección realizada el 7 de diciembre de 2026 (México), dataset original de solo
lectura `$DATASET_ROOT`. No se ejecutó Spark, procesamiento global
de frames ni entrenamiento. Los JSON contienen métricas agregadas y ordinales de
filas; no nombres de jugadores, resúmenes, URLs ni hashes de identidad del índice.

## Método reproducible

Desde la raíz del repositorio, con Python 3.12 y `osrparse==7.0.1`:

```bash
python3 scripts/data/discover_dataset.py --root $DATASET_ROOT --output docs/data/discovery_inventory.json
.venv/bin/python scripts/data/decode_sample.py --root $DATASET_ROOT --inventory docs/data/discovery_inventory.json --output docs/data/decoded_sample.json
```

Inventario: `os.walk` + stat; lectura CSV fila a fila. La versión final calcula
unicidad y diferencias de conjuntos usando solo hashes de metadatos en RAM, nunca
filas completas ni frames globales. El primer inventario tomó 68.22 s; la
reproducción independiente de Validation agregó contadores de unicidad/vacíos en
`docs/validation/independent_inventory.json`.
Las cabeceras NPY se leen con stdlib, sin NumPy ni pickle, con límite 64 KiB.
Los scripts rechazan salidas dentro del dataset. No acceden a red ni escriben raw.

Muestra: primeras filas de cada uno de los primeros 24 valores de mods distintos,
ordinales 0–481. Presupuesto máximo 24 OSR, 16 MiB comprimidos y 32 MiB de payload
por archivo antes de invocar osrparse. Leídos realmente 1,371,241 bytes; 24/24
éxitos; 244,639 frames devueltos y 5,514,575 bytes ASCII descomprimidos, 2.36 s
incluyendo decodificación, auditoría y compresión proxy. Reproducción final endurecida:
2.38 s, mismos frames, bytes y relaciones; añadió SHA256 de las 24 fuentes y
834,895 bytes de mapas leídos. La lectura CSV y operaciones de metadatos NO están
incluidas en esos contadores de bytes. No es benchmark escalable
ni muestra aleatoria: NO extrapolar prevalencia de fallos/mods, longitud o fps.
El JSON final incluye SHA256 de fuente; no publica hashes internos del replay
ni nombres/URLs de jugadores.

## Estructura y cobertura verificadas

| Recurso | Archivos | Bytes físicos |
| --- | ---: | ---: |
| index.csv | 1 | 180,194,689 |
| replays/osr/*.osr | 381,650 | 23,250,796,181 |
| replays/npy/*.npy | 381,650 | 6,064,958,980 |
| beatmaps/*.osu | 58,058 | 2,017,915,699 |
| Total | 821,359 | 31,513,865,549 |

CSV: 381,570 filas, 42 columnas incluida primera columna sin nombre. El JSON
incluye cabecera completa, tipos léxicos inferidos, nulos, rangos numéricos y todos
los valores/conteos de mods; no un DataFrame completo. Nulos observados:
playerName 6, beatmap-Artist 48, beatmap-Version 140, beatmap-Id y SetId 13,225 cada
uno. IDs de mapas se serializan como decimales (`3638479.0`), por lo que requieren
parseo validado, no cast directo a int. Ausencia léxica no prueba validez semántica.

Resolución exacta de rutas: `replays/osr/{replayHash}.osr`,
`replays/npy/{replayHash}.npy`, `beatmaps/{beatmapHash}.osu`.
Las 381,570 filas tienen las tres rutas presentes. Esto prueba presencia, no
integridad. Validation confirmó 381,570 replayHash únicos, cero duplicados y cero
filas CSV malformadas; 58,053 beatmapHash únicos. Diferencias exactas de conjuntos:
80 OSR, 80 NPY y 5 mapas sin referencia en el índice. Preservarlos y registrarlos
como no indexados; no eliminarlos ni incorporarlos silenciosamente.

OSR mínimo 268 bytes, máximo 2,030,997 bytes; mapa mínimo cero y máximo
17,894,535 bytes. Hay exactamente dos mapas de cero bytes. La existencia de mapas vacíos impide usar cobertura por ruta
como equivalente a correspondencia válida. Solo 24 mapas de muestra se hashearon:
MD5 contenido mapa = beatmapHash del índice = hash mapa cabecera OSR en 24/24.
No se afirma verificación MD5 de los 58,058 mapas.

`replayHash` del CSV coincide con MD5 del archivo OSR en 24/24; difiere del campo
`Replay.replay_hash` de la cabecera en 24/24. Contrato debe distinguir hash del
contenido fuente del identificador interno del replay. La muestra no prueba esta
convención en todos los archivos. Puntuación coincide índice/cabecera en 24/24.

NPY extremos: cabeceras v1.0, `descr=<f4`, C-order, shapes `(0,5)` y `(18036,5)`.
Cinco columnas NO demuestra su significado. Los NPY existentes son derivados de
procedencia/semántica no verificadas; no usarlos como fuente canónica para Silver.
El archivo vacío de frames es un caso real que exige estado explícito.

## Semántica observada de la muestra OSR

- Los 24 replays son modo 0; 23 versión 20221104, uno 20220424. No es evidencia
  de que toda la población sea osu!standard ni de cobertura de otras versiones.
- 4/24 mods del índice difieren de cabecera solo en bit 512 (Nightcore):
  1112/1624, 1098/1610, 65/577 y 80/592 (índice/cabecera). Preservar ambos campos,
  registrar discrepancia y usar bitmask de cabecera para semántica del replay;
  no normalizar/destruir bits de manera implícita.
- osrparse descarta las dos entradas iniciales `(256,-500)` y sentinel RNG final
  `dt=-12345`. En los 24 casos hay dos iniciales y un RNG. Raw cuenta = frames
  decodificados + 3. El delta inicial descartado puede ser -1 o positivo hasta
  34,798 ms. Sumar solo `Replay.replay_data` pierde ese offset; acumular el reloj
  raw antes de filtrar y conservar ordinal raw. No alinear mapas sin esa política.
- Frames devueltos por replay: 1,544–24,196. Deltas globales de la muestra:
  mínimo -34,795 ms, p50 16, p95 26, máximo 34,628; 23 negativos y 361 ceros.
  Timestamps relativos pueden ser negativos; no confundir con corrupción ni
  dividir por dt no positivo. Saltos negativos interiores necesitan segmentación
  explícita. No ordenar silenciosamente frames por tiempo.
- Coordenadas x [-170.6667,682.2222], y [-354.5571,423.5555], todas finitas;
  2,831 frames fuera de [0,512]×[0,384]. Conservar y marcar, no recortar.
- Máscaras de teclas observadas: 0,1,2,5,10,11,15,16,17,26. Preservar bitmask;
  separar estado de transición. Botones físicos/teclado tienen bits combinados;
  no tratar cada número como clase mutuamente excluyente.

## Hardware y viabilidad de almacenamiento

Entorno inspeccionado: 12 CPU lógicas, ~15 GiB RAM; Java 11 disponible; Python
3.12.3 base. RAM disponible variable (~6.4 GiB observados por Lead). No se encontró
Spark, pyarrow, NumPy, pandas ni sklearn en intérprete base; venv discovery solo
osrparse 7.0.1. No se instalaron dependencias pesadas. Disco libre ~4.7 GB es el
principal límite para escala, no el volumen raw ya existente.

Estimación explícita de fila frame estrecha: 40 bytes (ID numérico 8 + ordinal 4 +
x/y float64 16 + keys uint32 4 + dt int64 8), excluye t acumulado, flags, hashes,
metadatos, features y overhead. Muestra: 9,785,560 bytes, expansión 7.14× contra
OSR; aplicar esa razón a 23.25 GB produciría ~165.9 GB sin comprimir. Es proyección
sesgada y NO estimación de Parquet. Un proxy zlib del layout sin dt produjo
2,178,964 bytes y tampoco mide Parquet ni permite decidir espacio con seguridad.

Para planificación provisional considerar escenarios de 20,40,80 bytes/frame
(almacenamiento compacto a enriquecido): 83–332 GB sin comprimir por esta muestra;
no es intervalo estadístico ni límite real. Parquet podría reducir mucho volumen,
pero requiere piloto medido y margen para temporales/reintentos. Con ~4.7 GB libre
no es viable materializar globalmente tablas frame sin nuevo presupuesto y
medición. Priorizar muestra E2E, escribir Bronze como manifiestos que referencian
raw existente, publicar lotes pequeños y medir bytes/frames/Parquet antes de escala.
No duplicar raw ni convertir los NPY completos. No prometer decodificar 381k
replays antes de la entrega del 8 de diciembre; una muestra E2E validada y
benchmarks controlados dan evidencia universitaria más defendible.

## Dependencias y límites pendientes

Validation verificó unicidad/huérfanos/vacíos y auditó casos extremos en
`docs/validation/extrema_audit.json`: OSR de 268 bytes válido con 51 frames y
coordenadas máximas ~14,465/14,413; OSR de 2,030,997 bytes válido con 613,900
frames, 223,524 dt=0 y 178,721 eventos con máscaras keyboard sin mouse bit
(4/8/20/24). No clasificar estos bits como corrupción; conservar y marcar.
La muestra inicial no cubría esos extremos; refuerza la necesidad de flags
sin recorte, segmentación y presupuestos por tamaño/expansión. Architect congela contratos;
ML define splits y ventanas causales después de resolver reloj. Luego autorizar
piloto acotado Spark/Parquet. Falta procedencia/licencia verificable del dataset;
ni la URL remota del índice ni sus nombres prueban permisos de redistribución.
