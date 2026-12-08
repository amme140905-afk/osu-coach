# Validación Etapa 2 — pipeline funcional en muestra

Fecha de ejecución: 7 de diciembre de 2026, America/Mexico_City.
**PASS de los recorridos de 24 y 100 replays auditados y de recuperación sintética**.
Este informe no acredita procesamiento del corpus completo. La matriz de
benchmarks se audita separadamente en [benchmark_validation.md](benchmark_validation.md).

Resumen final de esta revisión: 50 unitarias PASS, integración reforzada PASS,
auditorías independientes 24/100/1,000 PASS. Solo los recorridos de 24 y 100
incluyen Gold/modelos; el alcance de 1,000 termina en Silver.

## Entrega final con artefactos locales

La validación final repetible corresponde a
[delivery100_audit.json](delivery100_audit.json): **141 checks PASS**, sobre el
run `delivery100-275e3388.json`, íntegramente en almacenamiento interno.
Conserva la misma selección first100 y los mismos 100,000 ejemplos/300,000
predicciones. Silver: 100 replays, 1,276,801 raw y 1,276,501 cursor; doce Parquet,
36,363,956 bytes. Esta vez las referencias físicas contienen exactamente 100
unidades, frente a los 112 almacenados en batches históricos de la ejecución
externa previa. No representa cobertura nueva: reutilizó 100/100 unidades Silver
y produjo cero frames nuevos durante ese run de entrega.

Se verificaron también cinco artefactos Gold/15,687,548 bytes y quince artefactos
modelo-predicciones/29,849,134 bytes. Los 24 ejemplos reconstruidos, 24 productos
escalares de coeficientes y nueve grupos de métricas pasaron de nuevo. Espacio
interno libre: 9,522,724,864 bytes antes y 9,270,407,168 después, manteniendo
reserva de 3 GiB. Los artefactos finales no requieren lecturas del NTFS externo.
Los controles externos anteriores permanecen como historial, no como dependencia
de la entrega final.

## Evidencia ejecutada

| Prueba | Resultado | Alcance verificable |
| --- | --- | --- |
| Suite unitaria sin Spark | 50 PASS | Decoder, lector independiente, Gold causal, métricas, configuración, recursos, lock y commits |
| Auditoría independiente de salidas reales | 135 checks PASS | 24 replays, 244,711 eventos raw, 244,639 eventos cursor; 24,000 ejemplos Gold |
| Checksums de salidas publicadas | PASS | Tres archivos Parquet Silver, 7,016,445 bytes; SHA-256 recalculado sin helper productivo |
| Contraste fuente→Silver | PASS | Tres OSR leídos mediante referencia independiente; SHA-256, bytes, conteos, mods, distribución de teclas y RNG |
| Integridad completa Silver de esta muestra | PASS | Claves únicas, FK, ordinales contiguos, tipos físicos, conteos y reloj recalculado antes de filtrar especiales |
| Reconstrucción Gold independiente | PASS | 24 ejemplos deterministas desde prefijos Silver, tolerancia absoluta 1e-8, bracket futuro e historia sin discontinuidades |
| Métricas de los tres modelos | PASS | Nueve grupos modelo/split; aritmética stdlib independiente micro/macro y mismos example_id |
| Integración incremental y recuperación reforzada | PASS, 15.111 s | Fixtures sintéticos y Spark local; incluye batch físico compartido con tres unidades y reducción de alcance |

### Ampliación: auditoría independiente de 100 replays

[stage2_100_audit.json](stage2_100_audit.json): **141 checks PASS**.
Bronze coincide con conteo CSV independiente en streaming de 381,570 filas,
180,194,689 bytes y SHA-256 completo. No carga el CSV completo a memoria.
Silver: 100 replays válidos, 1,276,801 eventos raw; 15 Parquet referenciados,
38,737,133 bytes con checksums verificados. Gold: 100,000 ejemplos, 24
features/labels reconstruidos independientemente; diez artefactos/15,868,179 bytes
verificados. Modelos/predicciones: 30 artefactos/29,986,854 bytes verificados.

Los 300,000 registros de predicción corresponden a tres modelos y las mismas
100,000 observaciones: 72,000 train, 13,000 validation y 15,000 test.
Se recalcularon los nueve grupos completos de métricas con fórmulas stdlib,
incluidos macro por replay y tolerancia de rango P95. Además, 24 predicciones
lineales se reconstruyeron mediante producto escalar de features y coeficientes
guardados en Parquet, sin usar `model.predict` ni el helper productivo.

| Modelo, test 100 replays | Error euclidiano medio | RMSE espacial |
| --- | ---: | ---: |
| Persistencia | 25.420814 | 37.042654 |
| Velocidad constante | 15.923597 | 27.108590 |
| Regresión lineal X/Y | 14.891854 | 22.870902 |

Estas cifras corresponden a los 15 replays/15,000 ejemplos asignados a test
dentro de la selección first100. No demuestran generalización a jugadores o
mapas nuevos. La auditoría se mantuvo dentro de su límite explícito de 450,000
predicciones por grupo modelo/split; el grupo mayor real contiene 72,000.
Espacio interno libre medido: 12,951,891,968 bytes antes y 12,938,256,384 después,
superior a reserva 3 GiB. No son medidas de pico de ocupación o RSS.

### Ampliación: auditoría Silver de 1,000 replays

[stage2_1000_audit.json](stage2_1000_audit.json): **26 checks PASS**.
Se verificaron 1,000 replays, 11,515,904 eventos raw y 11,512,918 cursor;
123 archivos Parquet/312,834,778 bytes con SHA-256 recalculado, claves únicas,
FK, ordinales contiguos, tipos y conteos reconciliados. Bronze volvió a contrastarse
con el índice completo en streaming. Tres fuentes de esta selección se decodificaron
con el lector de referencia independiente; no se decodificaron independientemente
los 1,000 OSR ni se llevó la tabla completa al driver.

La opción `--light-silver` omite la ventana acumulada de reloj sobre los
11.5 millones de eventos; esa comprobación completa sí pasó en 24 y 100.
No existe Gold/modelo de 1,000 en este run, y no se atribuyen los resultados
predictivos de 100 a toda esa selección. Espacio interno libre medido antes:
12,903,706,624 bytes; después: 12,866,912,256; reserva 3 GiB respetada.

Artefactos: [stage2_real_audit.json](stage2_real_audit.json) e
[incremental_integration.json](incremental_integration.json). El primero registra
el locator del run inmutable, checksum del manifiesto y fingerprints de Gold y
evaluación; no depende de que `control/latest_run.json` conserve el mismo run.

Los tres modelos publicaron las mismas 24,000 observaciones: 18,000 train, 2,000
validation y 4,000 test. El split se persiste por replay antes de las ventanas;
ningún replay atraviesa splits. La configuración nominal 70/15/15 usa buckets
hash, por lo que una muestra pequeña no reproduce exactamente esas proporciones.

## Resultados predictivos contrastados

Resultados micro en los 4,000 ejemplos test del experimento de Discovery;
unidades de coordenadas del replay, sin recorte al playfield:

| Modelo | Error euclidiano medio | RMSE espacial |
| --- | ---: | ---: |
| Persistencia | 37.008177 | 54.499201 |
| Velocidad constante | 26.829750 | 44.223777 |
| Regresión lineal X/Y | 22.793442 | 34.714859 |

Los valores se recalcularon desde las predicciones Parquet. MAE por eje y métricas
macro por replay también coinciden dentro de tolerancia absoluta 1e-7 y relativa
1e-9. El RMSE macro se calcula por replay antes de promediar, no promediando los
RMSE de los ejes. La muestra Discovery participó en el diseño del formato: este
resultado es evidencia funcional y evaluación preliminar, no test científico
independiente final ni garantía de generalización por jugador o mapa.

P95 productivo usa `percentile_approx` de Spark con accuracy 10,000. La referencia
ordena distancias y obtiene nearest-rank; se comprueba que el percentil aproximado
esté entre valores cuyos rangos difieren como máximo `max(1, ceil(n/10000))` del
rango exacto. En macro se promedian los límites por replay. No se exige igualdad
bit a bit entre cuantiles definidos mediante algoritmos diferentes.

## Escenarios de recuperación probados

La integración usa cuatro fuentes sintéticas bajo un directorio temporal propio;
la ejecución reforzada utilizó almacenamiento interno y reserva 3 GiB.
Elimina únicamente sus fixtures y salidas al terminar.
Mantiene el lock del perfil de configuración del proyecto. No altera fuentes
reales ni salidas reales. Perfiles con directorios control distintos tienen locks
distintos; el Lead serializó además los jobs entre perfiles para evitar concurrencia.

1. A de un archivo confirma una unidad; A+B confirma solo B y reutiliza A,
   incluso con lote configurado de 25 unidades y lote previo incompleto.
2. Repetir A+B tras cambiar batch_size y reserva de disco conserva resultados:
   cero archivos intentados y cero frames nuevos, dos archivos reutilizados.
3. Fallo inyectado después de escribir Parquet y antes del commit no añade
   manifiestos publicados. Recuperar A+B+C procesa únicamente C y conserva
   15 eventos raw únicos para tres replays, sin duplicados.
4. Reducir alcance vuelve a A sin exponer extras de batches reutilizados.
5. Alterar bytes de un Parquet sintético invalida checksum; se reconstruye
   su unidad, preservando evidencia histórica dañada. Los otros dos se reutilizan.
6. Truncar JSON de un commit sintético también permite reconstrucción sin abortar
   el conjunto. Casos JSON `[]`, `null` y checksum de tipo inválido se cubren en
   pruebas unitarias.
7. Añadir OSR sintético corrupto registra un replay fallido con error explícito;
   conserva tres replays válidos y sus 15 eventos. No hay pérdida silenciosa.
8. Primera escritura conjunta de tres fuentes en un solo batch y reducción a una
   reutiliza el batch físico con tres unidades, pero publica alcance lógico de
   una: cero intentos nuevos, cinco eventos y un replay. Así se ejercita el caso
   de extras físicos, no solo batches de una unidad.

## Casos unitarios relevantes

- Comparación independiente de reloj raw y offset +11,492 ms; ordinal raw frente
  a ordinal osrparse; marcadores y RNG cero preservados; SHA-256, MD5 fuente,
  MD5 nativo y mods de índice/header distintos sin sobreescritura.
- Corrupción, truncamiento, modo no soportado, límite de fuente y expansión LZMA,
  overflow signed-int64 de dt, keys, RNG y suma de deltas antes de serializar Spark.
- Trayectorias estacionarias y lineales con intervalos irregulares, targets exactos
  e interpolados, bracket estrictamente futuro y huecos sin extrapolación.
- Modificar futuro cambia el label si toca su bracket y conserva features del
  ancla; modificar fuera de su bracket conserva features y target. La referencia
  independiente rechaza features, pesos, horizonte o labels adulterados.
- dt cero/negativo, gaps, especiales y no finitos cortan historia; razones de
  exclusión reconcilian. Máscaras 4/8 sin mousebit son estados preservados.
- Cap determinista y split SHA-256 estable por replay; claves idénticas no se
  reparten por frame. Configuración rechaza destinos dentro del dataset, incluidos
  symlinks; reservas fallidas no crean capas y lock concurrente se rechaza.

## Comandos de reproducción

Desde raíz del repositorio, ejecutar secuencialmente, con dependencias fijadas y
el disco configurado disponible:

```bash
.venv/bin/python -m unittest discover -s tests/unit -v
OSU_COACH_INTEGRATION=1 OSU_COACH_INTEGRATION_TMP=work/stage2/integration-fixtures .venv/bin/python -m unittest discover -s tests/integration -v
.venv/bin/python scripts/validation/audit_pipeline.py --config configs/local.toml --run /ruta/configurada/reports/runs/run100.json --output docs/validation/stage2_100_audit.json --max-metric-rows 450000 --gold-samples 24 --spark-tmp work/stage2/spark-tmp-validation
.venv/bin/python scripts/validation/audit_pipeline.py --config configs/local.toml --run /ruta/configurada/reports/runs/run1000.json --output docs/validation/stage2_1000_audit.json --light-silver --spark-tmp work/stage2/spark-tmp-validation
```

El último `--run` debe apuntar al manifiesto real inmutable del experimento que
se quiere auditar; consultar `run_manifest_locator` en el JSON. La raíz de salida
se obtiene de configuración. El auditor no importa helpers de transformación,
lectura Silver, features ni métricas productivas. Lee Parquet con Spark y usa
referencias separadas para geometría, relojes, hashes y métricas.

Límites por defecto: CSV hasta 256 MiB en streaming, 512 MiB de checksums por grupo de salidas, tres fuentes OSR de hasta
2 MiB cada una, 24 ejemplos Gold y 200,000 predicciones por grupo modelo/split
para cálculo exacto local. Los conteos/joins/clocks completos se ejecutan mediante
Spark. Si un grupo excede el límite, el auditor detiene el cálculo y pide elegir
un run más pequeño o aumentar explícitamente un presupuesto permitido; no carga
el corpus completo al driver ni presenta una muestra como total.

## Límites de aceptación

La integración simula una excepción controlada, no un corte eléctrico. No se
reentrenaron independientemente las regresiones: se verificó el código de ajuste
solo en train y se recalcularon sus métricas y observaciones de evaluación.
24 ejemplos cubren el cálculo de features/labels de forma independiente; no se
han reconstruido todos los ejemplos Gold. Los asserts de integridad Silver sí
cubren todas las filas de la muestra auditada. No hubo jobs Spark simultáneos.

Se observaron bloqueos de E/S en un sidecar CRC de Bronze y al abrir metadata
shuffle en NTFS externo. Dos intentos de auditoría se detuvieron sin alterar
fuentes ni capas publicadas. Leer el footer Parquet real sí funcionó. La solución
verificada usa scratch interno acotado y Hadoop `LocalFileSystem` con verificación
y escritura de sidecars CRC deshabilitadas; integridad mediante SHA-256 propios.
No se usa `RawLocalFileSystem` global: un intento reveló incompatibilidad real
con `LinearRegressionModel.load` por el cast de Hadoop `getLocal`. El runtime
conserva la clase LocalFileSystem y la compatibilidad; la auditoría de coeficientes
lee directamente los datos Parquet del modelo. No se cambió el montaje.
Estos intentos operativos no se cuentan como benchmarks ni ejecuciones aceptadas.

Spark emitió advertencias de biblioteca Hadoop nativa ausente y ResourceWarnings
de sockets Python al recoger pequeños metadatos; las suites finalizaron con exit 0.
Las comprobaciones no demuestran un clúster físico: se utilizó Spark local.
La auditoría Silver de 1,000 pasó con las limitaciones expuestas. La matriz
24/100/1,000 ×1/2/4 hilos también pasó sus controles independientes; consultar
el informe de benchmarks separado para tiempos y límites de interpretación.

## Actualización: auditoría de 100 replays

La auditoría independiente del prefijo 100 completó141 checks PASS. Comprende
1,276,801 eventos raw,1,276,501 cursor y 100,000 ejemplos Gold con 72/13/15 replays en
train/validation/test. Ver [stage2_100_audit.json](stage2_100_audit.json).
La suite unitaria actual suma 50 PASS. Silver de 1,000 se ejecutó sin Gold/modelos;
no atribuirle la auditoría Gold de 100 ni cobertura de corpus completo.
