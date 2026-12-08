# Data Engine v0.1 — implementación de Bronze/Silver

Estado: código implementado, ejecución y aceptación coordinadas por Lead/Validation.
No equivale a corpus completo procesado. El decoder puro no importa Spark.

## API

```python
from osu_coach.ingestion.engine import ingest_bronze, process_silver, read_silver
bronze = ingest_bronze(spark, cfg)
silver = process_silver(spark, cfg, selection='discovery', sample_size=24)
frames, replays = read_silver(spark, silver)
```

`selection='first'` selecciona los primeros N ordinales CSV de forma determinista;
`discovery` usa ordinales de `docs/data/discovery_inventory.json`. No se anuncia
muestreo aleatorio ni cobertura estadística. El manifiesto persiste selección,
hash SHA256 de cada fuente, metadatos técnicos y método. Configuración central
proporciona todas las rutas y límites de procesamiento. Nombres internos de capas
son relativos a esas rutas; no hay rutas específicas del equipo en lógica.

Bronze ingiere TODO `index.csv` con esquema léxico explícito de 42 columnas vía
Spark, excluye `playerName`, `summary` y `osrReplayUrl` de publicación. Tipos de
`row_index` y `mods` se convierten explícitamente a long, otras columnas conservan
representación de origen. No se materializa copia de OSR/OSU/NPY. El alias
`control/bronze_latest.json` referencia snapshot inmutable y su checksum fuente.

Silver devuelve `frames_paths`, `replays_paths`, `selected_replay_ids`,
`selected_relative_paths`, `batch_selections`, métricas, rutas de selección y
snapshot. **Usar siempre `read_silver`**: los archivos de un lote compartido pueden
contener replays ajenos a una selección más pequeña. Este helper aplica asignación
explícita fuente→lote y filtros por lote; no descarta duplicados silenciosamente.
Gold y validación deben comprobar unicidad de `(replay_id,raw_event_index)`.

## Decoder y esquemas

`decoding.osr.decode_replay(path, **limits)` devuelve `{'replay': dict, 'frames':
list[dict]}`. Esquemas Spark explícitos en `contracts/schemas.py`, versión
`1.0.0`; decoder `osrparse7.0.1+raw-v1.1`.

Cada evento raw se preserva con `raw_event_index`, `decoder_event_index` nullable,
`dt_raw_ms`, `t_raw_replay_ms`, `t_decoder_ms`, `decoder_clock_offset_ms`, `x_raw`,
`y_raw`, `keys_raw`, `mods_raw`, `frame_kind` y `quality_flags`.
`initial_marker` avanza reloj raw y no el del decoder; `rng_seed` se conserva pero
no avanza ninguno (tiempos nulos); `cursor` conserva ambos relojes. `keys_raw` del
sentinel RNG es semilla, no pulsación. El decoder contrasta cuenta cursor con
osrparse. Todas las entradas siguen en orden raw. No clip ni reordenamiento.

Identificadores separados: replay_id=SHA256 de bytes fuente; source_md5;
index_replay_hash; header_replay_hash; index_beatmap_hash y header_beatmap_hash.
`mods_index` y `mods_raw` no se normalizan ni confluyen. Discrepancias se marcan.
Coordenadas no finitas/fuera de campo, dt negativos/cero y bits desconocidos se
conservan con flags. Teclas 4/8/20/24 son estados válidos, no corrupción.

Deltas, teclas y relojes se validan contra signed int64 y ordinal contra int32;
overflow se aísla como error de fuente antes de serializar Spark.
Límites de bytes fuente, expansión y memoria LZMA son configurables; antes de
osrparse se verifica payload acotado y sin trailing LZMA. Modos distintos de 0 no
se soportan en este adaptador y se registran como error. Un archivo fallido produce
fila metadata `status=error` y cero frames; no aborta las demás fuentes. No se
publican nombres de jugadores ni cadenas potencialmente personales de cabecera.

## Incrementalidad y publicación

SHA256 fuente se verifica cada ejecución. Identidad de unidad incluye fuente,
ruta, metadatos de índice; compatibilidad incluye versión esquema/decoder y límites
semánticos. Número de particiones, batch_size y reservas NO alteran compatibilidad.
Se reutilizan unidades de lotes previos aunque nueva selección o frontera de lote
cambie: A→A+B procesa únicamente B; snapshots contienen alcance explícito.

Decodificación ocurre en `RDD.map` Spark; un caché `DISK_ONLY` evita repetir decoder
al escribir metadata y frames. Lotes por defecto de 25 fuentes generan Parquet
agrupado (frames repartidos por configuración y metadata coalesced a uno), no un
archivo por replay. Solo metadata de cada lote acotado vuelve al driver.

Los archivos se escriben en staging separado. Se comprueba roundtrip count frente
a suma de cuentas decoder, se hashea cada Parquet SHA256, se hace fsync de archivos,
se publica `_COMMIT.json` mediante fsync+rename y se renombra directorio de manera
atómica. Solo commits completos con todos los checksums coincidentes pueden
reutilizarse. JSON inválido se ignora; un lote corrupto se preserva como evidencia
y la reconstrucción usa nueva ruta repair. Un commit publicado nunca se sobrescribe.
`fail_after_write=True` inyecta fallo antes de publicar: staging incompleto queda
sin commit y se ignora en el siguiente intento. Esta opción es para validación.

El modelo operativo es un solo escritor Spark local, protegido por job lock del
orquestador. No se promete coordinación distribuida, transacciones entre máquinas
ni semántica de object storage. fsync/rename dependen del filesystem probado por
Lead. Selecciones y aliases son referencias mutables atómicas; lotes son inmutables.

## Contabilidad y límites

- `files_selected` alcance de fuentes; `files_attempted` nuevas unidades; `files_reused`
  unidades confirmadas reutilizadas. `files_succeeded`/`files_failed` describen el
  alcance efectivo, incluyen resultados reutilizados.
- `frames_effective` incluye markers y RNG; `cursor_frames_effective` los separa;
  `frames_new` solo nuevos frames confirmados. `replays_effective` son éxitos.
- `osr_bytes_processed` cuenta bytes originales de nuevas fuentes exitosas;
  `source_verification_bytes` cuenta verificación SHA256, separada de decodificación.
  Estos son contadores lógicos; no afirman I/O físico total, caché del SO, CSV ni
  bytes de intentos fallidos. Un hash leído de nuevo no es replay nuevo.
- `output_parquet_bytes` es tamaño físico de lotes REFERENCIADOS, puede incluir
  fuentes fuera de selección; `stored_source_units_in_referenced_batches` expone
  esa diferencia. No presentarlo como tamaño exclusivo de filas seleccionadas.
- Reservas interna/externa se verifican antes de cada lote; no se elimina contenido
  ajeno ni se limpia automáticamente staging fallido/histórico corrupto.

Benchmark limpio debe usar raíz de salida propia; benchmark de reutilización debe
usar misma raíz y reportar `files_attempted=0`. Unidades corruptas y faltantes
requieren auditoría independiente; presencia en índice nunca prueba integridad.
