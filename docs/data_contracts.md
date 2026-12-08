# Contratos de datos — v1.0.0 implementado

Fecha: 2026-12-07. StructType y Parquet están implementados en
`src/osu_coach/contracts/schemas.py` y `src/osu_coach/features/engine.py`.
Las ejecuciones completas de 24/100 materializaron Bronze/Silver/Gold/modelos;
Silver de 1,000 se ejecutó sin Gold/modelos. Auditorías independientes24/100
PASS (135/141 checks),50 unitarios PASS; benchmarks9/9 PASS; recuperación E2E 100 local final en curso. Los hechos de fuente
provienen de [inventario independiente](validation/independent_inventory.json),
[muestra](data/decoded_sample.json) y [extremos](validation/extrema_audit.json).

## Contrato fuente: índice completo

CSV con 381,570 filas, 42 columnas, cero filas con campos faltantes/extra y cero
replayHash duplicado. La primera cabecera es cadena vacía, no un identificador de
replay; sus valores 0..139170 no son únicos garantizados. El lector CSV usa las 42 columnas como string nullable. Bronze publicado excluye
summary/playerName/osrReplayUrl, renombra la cabecera vacía a row_index long y
convierte mods a long; conserva las otras 37 como string y añade schema_version.
Son 39 columnas procedentes del índice más la versión. No añade source_id ni
index_row_number a cada fila; SHA-256 del CSV completo y bytes están en commit.
El original conserva las 42 columnas intactas. Los tipos de trabajo de la tabla
son interpretación futura; salvo row_index/mods, no implican conversiones ejecutadas. Nulls son los detectados por el inspector,
no prueba de validez semántica. Los rangos léxicos completos están en JSON enlazado.

| # | Columna exacta | Tipo semántico de trabajo | Nulos observados | Tratamiento |
| --- | --- | --- | --- | --- |
| 0 | `` | long nullable | 0 | Ordinal heredado; no clave |
| 1 | `replayHash` | string | 0 | Preservar ceros; validar hexadecimal32, luego contraste hash |
| 2 | `beatmapHash` | string | 0 | Preservar ceros; validar hexadecimal32, luego contraste hash |
| 3 | `summary` | string | 0 | Sensible/local; no publicar valores |
| 4 | `date` | string | 0 | Formato/zona no congelados; no timestamp inferido |
| 5 | `playerName` | string | 6 | Sensible/local; no publicar valores |
| 6 | `modsReadable` | string | 0 | Metadato; no input ML inicial |
| 7 | `mods` | long nullable | 0 | Declaración índice; autoridad mods del header |
| 8 | `performance-IsFail` | boolean nullable | 0 | Derivado global excluido ML |
| 9 | `performance-Accuracy` | double nullable | 0 | Rango léxico0..1; excluido ML |
| 10 | `performance-Score` | long nullable | 0 | Conservar extremos/sentinels; excluido ML |
| 11 | `performance-300s` | long nullable | 0 | Conservar extremos/sentinels; excluido ML |
| 12 | `performance-100s` | long nullable | 0 | Conservar extremos/sentinels; excluido ML |
| 13 | `performance-50s` | long nullable | 0 | Conservar extremos/sentinels; excluido ML |
| 14 | `performance-Misses` | long nullable | 0 | Conservar extremos/sentinels; excluido ML |
| 15 | `performance-Geki` | long nullable | 0 | Conservar extremos/sentinels; excluido ML |
| 16 | `performance-Katu` | long nullable | 0 | Conservar extremos/sentinels; excluido ML |
| 17 | `performance-MaxCombo` | long nullable | 0 | Conservar extremos/sentinels; excluido ML |
| 18 | `performance-IsFC` | boolean nullable | 0 | Derivado global excluido ML |
| 19 | `beatmap-Artist` | string | 48 | Metadato; no input ML inicial |
| 20 | `beatmap-Title` | string | 0 | Metadato; no input ML inicial |
| 21 | `beatmap-Version` | string | 140 | Metadato; no input ML inicial |
| 22 | `beatmap-Id` | long nullable | 13225 | Texto observado decimal; validar integralidad antes de convertir |
| 23 | `beatmap-SetId` | long nullable | 13225 | Texto observado decimal; validar integralidad antes de convertir |
| 24 | `beatmap-BPMMin` | double nullable | 0 | Conservar raw; flags de rango/overflow; no input ML |
| 25 | `beatmap-BPMMax` | double nullable | 0 | Conservar raw; flags de rango/overflow; no input ML |
| 26 | `beatmap-HP` | double nullable | 0 | Conservar raw; flags de rango/overflow; no input ML |
| 27 | `beatmap-OD` | double nullable | 0 | Conservar raw; flags de rango/overflow; no input ML |
| 28 | `beatmap-AR` | double nullable | 0 | Conservar raw; flags de rango/overflow; no input ML |
| 29 | `beatmap-CS` | double nullable | 0 | Conservar raw; flags de rango/overflow; no input ML |
| 30 | `beatmap-MaxCombo` | long nullable | 0 | Metadato sin asumir integridad |
| 31 | `beatmap-HitObjects` | long nullable | 0 | Metadato sin asumir integridad |
| 32 | `beatmap-Circles` | long nullable | 0 | Metadato sin asumir integridad |
| 33 | `beatmap-Sliders` | long nullable | 0 | Metadato sin asumir integridad |
| 34 | `beatmap-Spinners` | long nullable | 0 | Metadato sin asumir integridad |
| 35 | `beatmapPlay-BPMMin` | double nullable | 0 | Conservar raw; flags de rango/overflow; no input ML |
| 36 | `beatmapPlay-BPMMax` | double nullable | 0 | Conservar raw; flags de rango/overflow; no input ML |
| 37 | `beatmapPlay-HP` | double nullable | 0 | Conservar raw; flags de rango/overflow; no input ML |
| 38 | `beatmapPlay-OD` | double nullable | 0 | Conservar raw; flags de rango/overflow; no input ML |
| 39 | `beatmapPlay-AR` | double nullable | 0 | Conservar raw; flags de rango/overflow; no input ML |
| 40 | `beatmapPlay-CS` | double nullable | 0 | Conservar raw; flags de rango/overflow; no input ML |
| 41 | `osrReplayUrl` | string | 0 | Sensible/local; no publicar valores |

No inferir numéricos de hashes, nombres o títulos: hay un replayHash compuesto solo
por dígitos y nombres numéricos. Score alcanza 4294967295; 300s/Geki/combo 65535:
no int32 signed ni convertir extremos en datos válidos o nulos sin política.
beatmap-MaxCombo va de -928 a 38750000587; BPMMax/beatmapPlay-BPMMax llega a
aproximadamente 6e304. Son anomalías de metadatos, no features fiables. Guardar
parse_status y flags de calidad, sin recorte ni correcciones silenciosas.

## Resolución, hashes y cobertura

Localizadores observados: `replays/osr/{replayHash}.osr`,
`replays/npy/{replayHash}.npy`, `beatmaps/{beatmapHash}.osu`. Las 381,570 filas
resuelven presencia de los tres. Hay 381,650 OSR y NPY cada uno (80 nombres sin
índice por tipo), 58,058 OSU (58,053 nombres referenciados y cinco sin índice), dos
OSU vacíos. Presencia/uniquidad de nombre no prueba decodificación ni hash de contenido.
Inventariar también los no indexados, asignar index_status=unindexed y no descartarlos.

Distinguir obligatoriamente:

- `content_sha256`: bytes físicos, identidad de fuente y replay_id OSR.
- `source_md5`: MD5 de bytes OSR; coincide con replayHash índice 24/24.
- `header_replay_hash`: campo nativo de OSR; coincide con índice 0/24, no usarlo
  como localizador ni asumir que es MD5 del archivo.
- `index_replay_hash`, `index_beatmap_hash`: declaraciones string del CSV.
- `header_beatmap_hash` y `beatmap_content_md5`: coinciden con índice 24/24; solo
  asociación verificada permite matched. Un mapa vacío es invalid, no missing.

Registrar hash_check_status por comparación; desconocido no equivale a false.
No generalizar 24/24 a toda la colección. NPY no tiene semántica de columnas
verificada; no es ground truth ni fuente del baseline.

## Esquemas físicos implementados

Schema version=1.0.0; decoder version=osrparse7.0.1+raw-v1.1. Int/Long son
signed32/signed64, double IEEE754 y quality_flags=array<string> sin elementos null.
Los StructField Silver permiten null físicamente para errores y eventos especiales;
las reglas siguientes definen cuándo se acepta. Identidad: replay_id=SHA-256 OSR.
No existe aún tabla separada sources/index_links/failures/beatmaps/objects; el
control de fuentes está en manifests, y fallos en replays.status/error_code.

| Tabla | Campos físicos y tipos |
| --- | --- |
| replays | replay_id string, source_relative_path string, source_bytes long, source_md5 string, index_replay_hash string, header_replay_hash string, index_beatmap_hash string, header_beatmap_hash string, mods_index long, mods_raw long, mode int, game_version int, raw_event_count long, cursor_event_count long, schema_version string, decoder_version string, status string, error_code string, quality_flags array<string> |
| frames | replay_id string, raw_event_index int, decoder_event_index int nullable, dt_raw_ms long, t_raw_replay_ms long nullable, t_decoder_ms long nullable, decoder_clock_offset_ms long nullable, x_raw double, y_raw double, keys_raw long, frame_kind string, mods_raw long, quality_flags array<string>, schema_version string, decoder_version string |
| splits | replay_id string, split string, split_policy_version string |
| examples | schema_version string, example_id string, replay_id string, segment_id string, anchor_raw_event_index long, t_anchor_ms long, horizon_ms long, history_spec_version string, label_policy_version string, features array<double>, target_x double, target_y double, target_time_ms long, label_left_raw_event_index long, label_right_raw_event_index long, label_weight_right double, label_kind string, split string, split_policy_version string |
| predictions | example_id string, replay_id string, split string, target_x double, target_y double, t_anchor_ms long, horizon_ms long, prediction_x double, prediction_y double, model string |

Claves: frames=(replay_id, raw_event_index); examples=example_id; splits=replay_id;
predictions=(model, example_id). No duplicados permitidos dentro del snapshot.
Sources alias se resuelven en batch_selections; toda lectura Silver pasa por
read_silver, que no hace deduplicación silenciosa. Un replay correcto tiene
status=ok, error_code=null y contadores acordes a frames. Un error tiene status=error,
error_code y cero frames; otros campos pueden ser null. Un modo incompatible usa
error_code con unsupported_game_mode; no hay enum unsupported distinto implementado.

En frames RNG: t_raw_replay_ms/t_decoder_ms/decoder_clock_offset_ms y
decoder_event_index son null; conserva dt, x/y/keys para trazabilidad. Marcadores:
reloj raw presente, reloj decoder/offset/index null. Cursor: índices y relojes
presentes. Todo entero se valida antes de emitir; exceso signed64 produce error
por fuente. Índices raw excediendo int32 también se rechazan con causa.

Gold conserva prefix causal y linaje target; features tiene 17 double finitos en
orden [trajectory_design.md](ml/trajectory_design.md). Split estable SHA256 de
seed:replay_id modulo100: <70train,<85validation, resto test. Se persiste antes de
ventanas. No existe player_key en salida ni se promete evaluación entre jugadores.
Los modelos solo ajustan train. Las métricas agregadas residen en evaluation.json,
no en columnas de predicciones. Manifest Gold guarda configuración, nombres de
features, cobertura, checksums y silver_scope completo con batch_selections.

## Eventos, reloj, pulsaciones y calidad

`frame_kind` implementado: initial_marker, cursor, rng_seed. El RNG final dt=-12345
no se acumula ni interpreta como input. Los dos eventos iniciales x256/y-500 se
preservan con decoder_event_index=null. Antes de filtrar, acumular dt de eventos
raw no RNG en orden de ordinal para t_raw_replay_ms; conserva retrocesos/negativos.
decoder_clock_offset_ms es suma de dt de inicializadores omitidos por osrparse,
observada de -1 a 34,798 ms en muestra. No afirmar reloj de mapa/tiempo real normalizado.
La implementación verifica conteo osrparse/raw y conserva política raw-v1.1;
la auditoría independiente contrasta contenido y resultados.

No ordenar por timestamp para reconstruir secuencia. `segment_id` de Gold se deriva
determinísticamente de replay/política/primer rawordinal: se corta ante
especial, no finito, dt<=0 o gap>100 ms. Una ventana nueva requiere historia suficiente;
no pierde los eventos originales de Silver. Cortar dt0 puede excluir mucho en el
OSR mayor (223,524 dt=0): reportar cobertura, no suavizar para mejorar métricas de test.

M1=1, M2=2, K1=4, K2=8, SMOKE=16 según osrparse 7.0.1. Preservar keys_raw y derivar
estados por bits; edges current&~previous y previous&~current son observados, no
aciertos ni timestamps físicos exactos. Primer estado de segmento tiene edges
null. No exigir mousebit con keyboard: el extremo mayor contiene 178,721 casos de
4/8/20/24 sin mousebit y osrparse decodifica correctamente. Unknown_bits solo flag.

Coordenadas fuera del área nominal son flags diagnósticos, no corrupción:
el OSR mínimo de 268 B tiene 51 frames osrparse y valores de hasta 14,465.78/14,413.33;
el mayor de 2,030,997 B tiene 613,900 frames osrparse. Conservar sin recortar; reportar
error estratificado y no descartar solo por estar fuera. No convertir mods índice
a header silenciosamente ni aplicar DT/HT/HR sin política separada verificada.

Gold implementa h=32 ms, historia3observaciones<=100 ms y bracket label<=50 ms posterior
al ancla, sin extrapolación; cobertura medida en 24/100 y auditada independientemente. Interpolación
futura solo para target; guardar sus índices/peso. Split antes de ventanas, por
jugador si identidad fiable; fallback explícito por replay y mapas compartidos
reportados. Ajuste train-only; consultar protocolo ML para métricas micro/macro.

## Versionado y aceptación

Versión mayor cambia clave/unidad/reloj/semántica; menor añade campo opcional con
prueba de compatibilidad. No mezclar versiones incompatibles en snapshot publicado.
StructType, Parquet y recorridos 24/100 están ejecutados. La validación independiente
contrastó raw, integridad, Gold, splits y predicciones:135 checks en 24 y141 en 100 PASS.
Recuperación e incremental pasaron integración sintética. Silver de 1,000 no implica
Gold/modelos de ese alcance. Benchmarks comparativos9/9 PASS;ver [método](benchmarks/README.md).
No se considera validado todo el corpus por éxito de una muestra.

## Control implementado y diferencias frente al diseño inicial

El control usa JSON/JSONL y biblioteca estándar, sin base de datos ni ledger de
attempts normalizado. No existe estado running durable por unidad. Se recupera
comparando selecciones con commits íntegros; staging sin commit no es visible.

| Artefacto | Contenido real |
| --- | --- |
| Bronze _COMMIT.json | stage, schema_version, source_sha256, rows, source_bytes, parquet_sha256 |
| selección JSON | selection, selection_id, items con row_index/relative_path/hash/bytes/metadatos declarados |
| Silver _COMMIT.json | batch_id, stage, schema_version, decoder_version, semantic, selected/succeeded/failed, bytes/frame counts, sources, source_results, parquet_sha256 |
| snapshot Silver | batch_commits, batch_selections, frames_paths/replays_paths, selected_replay_ids/relative_paths, métricas, snapshot_path/selection_path |
| Gold manifest.json | fingerprint, paths explícitos, cobertura, configuración ML, feature_names, split_policy, silver_scope completo, artifact_checksums |
| evaluation.json | fingerprint, modelos/paths, métricas y quantile_method, split_counts, model_spec, Gold manifest, elapsed_seconds, limitaciones, artifact_checksums |
| latest_run.json | runtime/selección/tamaño, Bronze/Silver/Gold/evaluación/figuras, recursos antes/después, elapsed_seconds; puntero al último run, no histórico único |

Los informes de runs se conservan bajo reports/runs. Originales no se duplican;
fallos guardan referencia y error_code. No existe sistema de reintentos configurables
por clase de fallo; una nueva ejecución decide reutilización desde commits. Las
salidas físicas tienen checksums streaming. Bronze/Silver usan fsync de datos y
manifest/directorio; Gold/modelos checksums+rename sin garantía power-loss idéntica.
Los lectores aceptan únicamente el alcance explícito del snapshot, sin glob global.

### Contadores físicos actuales

Silver.metrics incluye files_selected/attempted/succeeded/failed/reused,
osr_bytes_processed (nuevos éxitos), source_verification_bytes (alcance seleccionado),
replays_effective, frames_effective/cursor_frames_effective, frames_new,
output_parquet_bytes, stored_source_units_in_referenced_batches, elapsed_seconds
y throughput nuevo. Bytes de Parquet referenciado pueden incluir fuentes extra de
batches reutilizados; no adjudicar esos bytes íntegros al alcance filtrado. No se
miden todos los bytes físicos de I/O/retries ni peak RSS por defecto. No llamarlos
cero ni contadores implementados. Replays efectivos no equivalen a archivos físicos
si hay aliases. Gold separa cursor_candidates/exclusiones/eligible_before_cap/cap,
labels exactos/interpolados y selected_examples. La identidad de experimento no
altera Silver canónico.

## Contrato de evidencia de benchmark

[results.json](benchmarks/results.json) conserva tamaño, hilos/particiones, tiempo
Silver, archivos fallidos/correctos, bytes fuente/Parquet, eventos, throughput, RSS
sumado y resumen lógico por celda. Nueve casos, una repetición. Snapshotlocators e
identificadores completos permanecen locales; el JSON publicado es agregado.
La clave histórica minimum_external_free_bytes mide el filesystem del ensayo
(interno), no el disco externo. La auditoría lo etiqueta
minimum_trial_filesystem_free_bytes. RSS incluye comparación lógica, el cronómetro
no; no asumir ventanas de medición idénticas ni memoria física única.
