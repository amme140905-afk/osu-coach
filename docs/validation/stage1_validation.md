# Validación de discovery — 2026-12-07

Estado: **viable para piloto acotado con controles; no autoriza escala ni entrenamiento**.
La entrega es el 8 de diciembre de 2026. Se prioriza preservar datos y resolver
semántica temporal frente a optimizaciones. No se modificó el dataset original.

## Evidencia y cobertura

| Verificación | Resultado | Alcance |
| --- | --- | --- |
| Fixtures sintéticos de formato/límites/reloj/corrupción | PASS: 15 pruebas | `tests/unit/test_osr_reference.py`; Python 3.12 + osrparse 7.0.1 para un contraste |
| Reproducción inventario actualizado Data | PASS | Streaming CSV/metadatos, 77.74 s; mismo algoritmo de Data, no implementación independiente |
| Comparación independiente OSR/índice/mapas | Integridad/decoder PASS: 45 checks; metadatos 4 PASS y 1 discrepancia | Cinco replays; referencia stdlib independiente |
| Hash SHA-256 y origen reproducible | PASS | Cinco filas de índice + dos extremos; JSON sin nombres de jugador ni MD5 nativo publicado |
| OSR mínimo/máximo por tamaño | PASS de lectura; anomalías de calidad | Dos archivos, 2,031,265 bytes; no muestra aleatoria |
| NPY mínimo y beatmap mínimo | PASS de inspección | Un header NPY; metadatos de mapa vacío; semántica NPY no validada |
| Integridad completa de población/Parquet/pipeline | NO EVALUADA | No existe todavía procesamiento ni salidas definitivas |

Los JSON son [sample_audit.json](sample_audit.json),
[extrema_audit.json](extrema_audit.json) y
[independent_inventory.json](independent_inventory.json). El informe de Data de
24 replays es evidencia adicional, no debe sumarse como muestra independiente:
los cinco primeros controles vuelven a leer parte de sus mismos archivos.

## Hallazgos reconciliados

1. Inventario reproducido: 381,650 OSR, 381,650 NPY y 58,058 OSU. Índice:
   381,570 filas y hashes replay únicos; cero filas extra/incompletas y duplicados
   de replayHash. Todas las filas referencian archivos OSR/NPY/OSU existentes.
   Se registran **80 OSR, 80 NPY y cinco OSU sin referencia en el índice** por
   nombre. No inferir que esos archivos sean inválidos ni borrarlos. Dos OSU
   miden cero bytes; la existencia por ruta no acredita integridad del beatmap.
2. Cinco de cinco replays auditados: `index.replayHash` coincide con MD5 de
   bytes completos OSR; difiere del MD5 nativo almacenado en su header. No son
   identidades intercambiables. SHA-256 de fuente permanece identidad nueva
   de contenido. Cinco de cinco mapas coinciden por MD5 de bytes con el hash de
   índice y de header OSR. No se verificaron todos los hashes de la población.
3. **FAIL explícito de consistencia**, no corrupción OSR: fila de datos 13
   (base cero) contiene mods índice 1112 y header 1624, diferencia bit 512
   Nightcore. El header coincide con osrparse y se conserva autoritativo para
   replay; guardar ambos valores y un flag de discrepancia. Data observa cuatro
   casos similares en sus 24 replays. No normalizar ni sobrescribir el índice.
4. osrparse 7.0.1 elimina las primeras dos filas si contienen x=256,y=-500 y
   extrae el RNG terminal `dt=-12345`. Referencia independiente conserva filas
   originales y reconcilia exactamente conteos y sumas en cinco de cinco casos.
   Offset de marcadores observado: -1 ms y **+11,492 ms** (fila 168, HalfTime).
   `cumsum(parsed.time_delta)` pierde ese offset. No confundir timestamp Windows
   ticks de cabecera con la línea temporal de eventos. Conservar tiempo y orden
   crudos; alinear con objetos/timing solo después de verificar la convención.
5. Coordenadas fuera de 512x384 aparecen en replays que decodifican correctamente.
   El mínimo OSR tiene 51 frames osrparse y coordenadas cercanas a 14,465/14,413.
   El máximo tiene 613,900 frames osrparse, 223,524 dt cero y dt negativos;
   no ordenar solo por tiempo ni dividir por dt cero. Conservar y marcar;
   política de elegibilidad ML debe documentarse, sin clipping silencioso.
6. En los cinco casos del contraste no hay bits de teclado desconocidos ni
   teclado sin mousebit. **El extremo máximo sí contiene 178,721 filas raw con
   máscaras 4/8/20/24 sin mousebit correspondiente**. La wiki describe K1+M1
   y K2+M2, pero no permite rechazar automáticamente estas observaciones reales.
   Guardar `keys_raw` y bits por separado; `4` y `5` contienen K1. Las máscaras
   describen estados, las transiciones pulsado/liberado se derivan por replay y
   segmento continuo; el primer estado no prueba transición anterior.
7. NPY mínimo: 128 bytes, little endian float32, shape `(0,5)`, sin filas.
   No se ha demostrado significado de cinco columnas ni equivalencia con OSR:
   mantenerlo fuera de la fuente canónica del pipeline hasta validación específica.

## Reproducción

Desde raíz del repositorio (outputs fuera del dataset):

```bash
.venv/bin/python -m unittest discover -s tests/unit -v
python3 scripts/data/discover_dataset.py --root $DATASET_ROOT --output docs/validation/independent_inventory.json
python3 scripts/validation/audit_discovery.py --root $DATASET_ROOT --sample-report docs/data/decoded_sample.json --output docs/validation/sample_audit.json
.venv/bin/python scripts/validation/audit_extrema.py --root $DATASET_ROOT --output docs/validation/extrema_audit.json
```

El contraste devuelve exit 0 si pasa integridad/decoder, manteniendo explícito
`all_metadata_consistent=false` por la discrepancia de mods. No confundir ese
aviso con corrupción del replay ni borrar el indicador para obtener un éxito total.
Ejecutar lecturas secuencialmente; no competir con Spark/benchmarks. Referencia:
máximo 2 MiB fuente y 16 MiB texto por replay, LZMA memlimit 64 MiB. Extremos
escanea únicamente metadatos en streaming y decodifica dos archivos. El parser
es comprobador de discovery; no promete soportar todas las versiones OSR.

## Criterios siguientes antes de publicar el piloto

- Contrato debe separar fila raw, marcador inicial, RNG, evento osrparse y frame
  elegible; reconciliar todos sin descartes silenciosos. El RNG cero es presente.
- Tiempos negativos/cero y anomalías espaciales se preservan con razón de calidad;
  features usan solo dt positivo y causalidad por segmento. Ninguna conversión
  DT/HT/map-time se presume validada por haber leído el bitmask.
- Cada archivo planificado termina confirmado, reutilizado, fallido, no soportado
  o pendiente; bytes/frames de intentos no inflan datos únicos publicados.
- Pruebas futuras: corruptos y modos incompatibles en lote, roundtrip esquema y
  tipos Parquet, equivalencia local/Spark, integridad FK, A -> A+B, rerun idempotente,
  interrupción/recuperación y publicación atómica por manifiesto.
- ML: split por replay antes de ventanas; derivados de mismo replay/hashes alias
  no atraviesan splits. Transformaciones se ajustan solo en train. Evaluar horizonte,
  gaps y segmentos con fixtures manuales; métricas en unidades explícitas.
- Registrar bytes reales Parquet en muestra antes de extrapolar disco. Proyección
  Data de 165.9 GB es proxy de filas tipadas con sesgo de selección, no tamaño
  medido Parquet. Con ~4.7 GB disponibles no se acepta expansión completa.

## Fuentes primarias y límites

[Wiki oficial OSR](https://osu.ppy.sh/wiki/en/Client/File_formats/osr_%28file_format%29)
describe strings, hash MD5, timestamps, máscaras y RNG. Se contrastó además
fuente local `.venv/lib/python3.12/site-packages/osrparse/replay.py`, método
`_Unpacker.parse_replay_data` de osrparse 7.0.1, en vez de inferir su comportamiento
a partir del nombre de los campos. La regla de teclado mencionada por la wiki
se informa como discrepancia de documentación/observación, sin atribuir causa.

No se calculó checksum completo del índice, de todos los replays o de todos los
mapas; no se verificó licencia/procedencia ni semántica hitobjects; no hubo Spark,
Parquet, entrenamiento ni benchmark. Cero cambios en la fuente se garantiza por
los scripts de solo lectura y guardas de destino, no mediante un checksum previo
y posterior completo del dataset.
