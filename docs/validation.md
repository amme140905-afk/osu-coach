# Plan de validación y reproducibilidad

## Etapa 2 verificada — recorrido funcional

Informe: [stage2_validation.md](validation/stage2_validation.md).
Validación final de entrega local: [delivery100_audit.json](validation/delivery100_audit.json),
141 checks PASS, 100 replays, 100,000 ejemplos y 300,000 predicciones. Reutiliza
Silver sin cobertura nueva; los artefactos finales son internos y no dependen del
NTFS externo. Las ejecuciones anteriores siguientes se conservan como historial.
50 pruebas unitarias PASS; integración Spark incremental/recuperación PASS;
auditoría independiente de 24 replays con 135 checks PASS. Se contrastaron
244,711 eventos raw, 24,000 ejemplos Gold, mismos example_id de tres modelos y
nueve grupos de métricas micro/macro. La reconstrucción independiente de
features/labels cubrió 24 ejemplos; no todos los ejemplos Gold. Alcance y
presupuestos explícitos en el informe y JSON. Ampliación a 100 replays:
141 checks PASS, índice CSV completo contrastado en streaming, 100,000 ejemplos,
300,000 predicciones y 24 predicciones lineales reconstruidas desde coeficientes
guardados. Integración reforzada verifica batches con extras físicos.
No acredita el corpus completo. Los incidentes de E/S y el cambio verificado a
scratch interno/LocalFileSystem sin CRC sidecars están documentados en el informe.
Auditoría Silver de 1,000: 26 checks PASS, 11,515,904 eventos raw,
123 Parquet/312,834,778 bytes con checksum, integridad de claves y conteos.
Omite la ventana de reloj acumulado completa y no incluye Gold/modelos de 1,000.

Benchmark: [benchmark_validation.md](validation/benchmark_validation.md),
9/9 celdas PASS, tamaños24/100/1,000 ×1/2/4 hilos, cero reuso y fallos.
450 Parquet/1,015,682,574 bytes con SHA-256 independiente. Una repetición por
celda, caché probablemente caliente y resultados/scratch internos: sin afirmar
escalamiento de clúster ni equivalencia con rendimiento del disco externo.

## Etapa 1 verificada — discovery

Informe: [stage1_validation.md](validation/stage1_validation.md). Fixtures:
15 pruebas PASS con `.venv/bin/python -m unittest discover -s tests/unit -v`.
Contraste independiente de cinco replays: 45 checks de integridad/decoder PASS;
cinco checks de metadatos con cuatro coincidencias y una discrepancia de mods
Nightcore contra índice, conservada explícitamente sin declarar corrupción OSR.
Otros dos replays por tamaño extremo amplían cobertura de dt cero/negativo,
coordenadas fuera del playfield y máscaras de teclado sin mousebit.

Inventario streaming de Data reproducido; diferencia exacta por nombre:
80 OSR y 80 NPY sin fila índice, cinco mapas sin referencia, dos mapas vacíos.
Los checksums SHA-256 medidos solo cubren siete fuentes OSR; no integridad
completa del dataset. La igualdad de conteos no demuestra contenido válido.
Reloj raw, marcadores iniciales y RNG se conservan/reconcilian; acumular únicamente
los eventos que devuelve osrparse pierde offsets observados. Lecturas y comandos
acotados en el informe; sin procesamiento masivo, Spark, Parquet ni entrenamiento.

## Verificado en P0

Ver validation/setup-report.md. Solo configuración/scaffold: no existen pruebas
de pipeline, decodificación o ML ejecutables todavía. El script de scaffold evita
iniciar Spark y solo usa biblioteca estándar.

## Matriz exigida en desarrollo

| Área | Casos / evidencia requerida |
| --- | --- |
| OSR | válido mínimo, vacío, truncado, corrupción/descompresión, sentinelas, dt cero/negativo, orden y mods/versiones |
| OSU opcional | ausente, hash incompatible/ambiguo, sintaxis inválida, objetos/timing básicos, modo no soportado |
| Características | reposo, línea a velocidad constante, cambio de velocidad, huecos y bordes; fórmulas y tolerancias documentadas |
| Spark/Parquet | equivalencia con referencia pequeña, claves/esquemas, nulls, lectura tras escritura, rerun, duplicados y fallo parcial |
| ML | causalidad, split antes de ventanas, ausencia de solapamiento de replays, train-only preprocessing, targets y horizon, referencias triviales |
| Escala | reconciliación de snapshot, cuarentena, throughput, recursos, expansión, skew y archivos pequeños |
| Notebooks | ejecución desde kernel limpio, orden completo, límite de muestras y datos personales eliminados |

Tolerancias numéricas, límites de recursos y umbrales de cobertura se acuerdan y
registran tras P1, antes de evaluar el resultado correspondiente. Invariantes
exactos: cero claves duplicadas en tablas publicadas, cero referencias inválidas
sin causa, cero replay compartido entre splits y reconciliación completa.
No fijar un porcentaje arbitrario de mejora predictiva como criterio de aprobación.

## Paquete de reproducción futuro

Lockfile y versiones Python/PySpark/JDK; comandos explícitos para smoke, piloto y
full; configuración sin secretos; snapshot/manifest/checksums; revisión de código;
contratos y decoder; semilla y lista de splits; reglas de muestreo; métricas y
metadatos de hardware; notebooks y figuras regenerables. El fixture sintético
permite reproducir smoke sin descargar los 30 GB. Los datos reales no se redistribuyen.

## Validación independiente y recuperación

Validation mantiene comprobadores separados del camino de transformación: leer
Parquet publicado y manifiestos, recalcular conteos, claves, integridad referencial,
checksums y distribución de estados; no aceptar como prueba el log de éxito de Data.
Comparar una muestra trazable con fixtures de resultados conocidos o cálculo de
referencia independiente. Verificar también features, labels y métricas del baseline
con ejemplos manuales/sintéticos. No depender únicamente del mismo helper productivo
que se está validando. Firmar un informe por commit/snapshot con fallos y cobertura.

Pruebas de aceptación antes de escala:

1. Ejecutar A, luego A+B: se reutiliza A compatible, se procesa B y la vista no duplica claves.
2. Repetir A+B: mismo contenido lógico publicado y cero nuevas unidades decodificadas.
3. Interrumpir durante escritura y antes/después del commit: no aparecen salidas
   parciales; recuperación produce el mismo resultado que una ejecución limpia.
4. Corromper/eliminar una salida: se detecta commit inválido y se reconstruye su unidad.
5. Cambiar bytes de una entrada, versión de decoder o parámetro semántico: invalidar
   solo dependencias afectadas; cambiar recursos conserva resultados lógicos.
6. Incluir corruptos, incompatibles y retries: cada unidad tiene estado/motivo;
   intentos no inflan archivos/bytes/replays/frames efectivos. Si aparecen mapas
   posteriormente, verificar nueva versión de enriquecimiento y preservación del histórico.

## Benchmarks de rendimiento y escalabilidad

Después de validar el recorrido completo, congelar al menos tres muestras crecientes
(mínima, intermedia y mayor viable) y tres niveles de paralelismo dentro del hardware
real, con tres repeticiones por combinación. Si el hardware no permite tres niveles,
registrar la restricción y aprobar una matriz reducida antes de medir. Tamaños exactos
se eligen tras P1; no asumir archivos homogéneos. Conservar manifiestos y semillas;
preferir muestras anidadas y registrar composición/modos/tamaños para controlar sesgo.

Mantener versiones, parámetros semánticos y datos constantes al variar paralelismo.
Aislar ejecuciones; declarar caché fría/caliente, calentamiento y si el tiempo incluye
inicio Spark, lectura, escritura y validación. Separar costo de decodificación,
transformación y escritura. Medir wall time, mediana/dispersión, archivos/s, bytes de
fuente únicos/s, replays/s, frames/s, bytes de salida, memoria máxima disponible,
shuffle/spill, fallos y retries; indicar métricas no observables. Speedup = T_base/T_p;
eficiencia = speedup/(p/p_base) con p claramente definido y recursos registrados.
Variar particiones por sí solo no demuestra escalado entre máquinas.

Agregar escenarios de lote inicial, incremental y reanudado; reportar trabajo nuevo
y reutilizado por separado para no atribuir a throughput una ejecución sin trabajo.
Comparar claves/filas/checksums lógicos entre niveles con tolerancia numérica fijada;
no comparar bytes Parquet como igualdad semántica. Publicar resultados desfavorables.
Solo después proponer una optimización ante un cuello de botella medido y volver a
comparar contra esta referencia. No se han ejecutado benchmarks todavía.
