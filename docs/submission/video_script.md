# Video académico — osu! Coach v0.1

Duración objetivo exacta: **10:00**, doce secciones de 50 segundos. Narración
sintética en español mediante libespeak-ng; resultados reales del snapshot
`first100-fe9622cd.json` para modelos y `silver1000-283426fc.json` para telemetría. No es grabación de una voz humana ni demostración
del corpus completo. El guion se genera desde métricas y configuración, por lo
que una nueva ejecución puede cambiar los valores pronunciados.

## Reproducción

Requiere entorno del proyecto, `imageio-ffmpeg==0.6.0`, Pillow y biblioteca de
sistema libespeak-ng con voz española. No descarga medios ni entrena modelos.
El encoder usa un hilo para limitar competencia de CPU; ejecutar solamente
cuando termine el trabajo Spark coordinado. Ejemplo con rutas proporcionadas
por quien ejecuta:

```bash
.venv/bin/python scripts/submission/create_video.py \
  --run "/ruta/reports/runs/first100-fe9622cd.json" \
  --config configs/local.toml \
  --silver-run "/ruta/reports/runs/silver1000-283426fc.json" \
  --output "/ruta/de/entrega/osu-coach-v0.1-10min.mp4"
```

Opciones: `--voice-test` produce una muestra de voz de máximo cinco segundos;
`--prepare-only` genera imágenes y WAV, sin codificar; `--benchmarks` y
`--validation` (repetible) incorporan informes existentes sin inventar conteos. Los assets
y el manifiesto de fuente/duración/checksums se guardan en `submission/video-assets/`.
No incluir el MP4 ni assets de audio pesados en GitHub. El video final debe
entregarse como archivo local o mediante el mecanismo académico solicitado.
La duración se comprueba tanto contra el encabezado MP4 como contra detección
de duración por FFmpeg; el proceso falla si excede 600 ± 0.05 segundos.
Cada sección rellena con silencio únicamente el tiempo restante tras narración;
no corta frases. Las imágenes de datos provienen de PNG generados por Spark
y las métricas provienen del manifiesto. No se muestran rutas privadas, nombres
de jugadores ni registros internos de coordinación.

La prueba inicial de voz produjo 2.734 segundos a 22,050 Hz. El encoder completo
queda pendiente del turno de recursos autorizado. Si se proporciona la matriz
`--benchmarks`, la sección once muestra sus mediciones reales con una gráfica
generada desde `runs`. No estima varianza con una sola repetición ni declara
caché fría. El número de comprobaciones se deriva de listas `checks` de los
informes `--validation`, nunca de una constante.

## Guion sincronizado

### 00:00–00:50 — Propósito y alcance

Visual: Pipeline funcional de Big Data · v0.1. Lámina de texto.

osu Coach transforma replays de osu en datos verificables para analizar el movimiento del cursor. Esta versión entrega un motor de datos y una demostración predictiva completa. El recorrido incluye ingesta con Spark, decodificación, almacenamiento Parquet, características causales, entrenamiento, evaluación y visualización. El objetivo académico es demostrar ese recorrido con evidencia reproducible. No se implementan interfaces web, cuentas de usuario ni recomendaciones personalizadas. Las redes neuronales y los perfiles longitudinales quedan fuera de esta versión. Esta exposición utiliza narración sintética en español y resultados guardados de una ejecución real. Las siguientes secciones muestran qué se procesó, cómo se verificó y cuáles son sus límites.

### 00:50–01:40 — Dataset y cobertura

Visual: 381,570 filas de índice · 381,650 archivos OSR. Gráfica real: `corpus_coverage.png`.

El inventario completo encontró trescientos ochenta y un mil quinientas setenta filas en el índice, y trescientos ochenta y un mil seiscientos cincuenta archivos de replay. También hay beatmaps y archivos NumPy previamente existentes. Su presencia no demuestra que sean correctos ni permite asumir el significado de sus columnas. El índice completo se incorporó a Bronze, pero la decodificación y el experimento predictivo usan un subconjunto acotado. Por tanto, ingesta completa del índice no significa procesamiento completo del corpus. Se detectaron fuentes no indexadas y mapas vacíos. Los originales se conservan intactos, y cada selección queda registrada para repetir el experimento.

### 01:40–02:30 — Infraestructura reproducible

Visual: Spark local · almacenamiento externo · reservas. Lámina de texto.

El procesamiento utiliza PySpark en modo local, sobre un solo equipo. No se afirma que exista un clúster físico distribuido. Las versiones de Python, Java y Spark se fijaron y se comprobaron mediante consultas SQL, lectura y escritura Parquet y una prueba de regresión de MLlib. Un disco externo NTFS proporciona aproximadamente uno coma cincuenta y dos terabytes disponibles en la medición inicial. Las salidas de producción van al disco externo; el dataset original permanece local. Se encontraron bloqueos en temporales NTFS, por lo que se permite scratch interno configurable. Las rutas, el paralelismo y las reservas de espacio se controlan de forma centralizada. Se evita ejecutar trabajos intensivos simultáneos.

### 02:30–03:20 — Bronze, Silver y Gold

Visual: Manifiestos → eventos → ejemplos causales. Gráfica real: `volume.png`.

La arquitectura separa tres capas. Bronze conserva la ingesta del índice y los manifiestos técnicos, excluyendo nombre de jugador, resumen y dirección remota de la publicación. Silver contiene metadatos y eventos decodificados con esquemas explícitos y versionados. Gold construye ejemplos experimentales de movimiento a partir de Silver. El decodificador es Python independiente del motor Spark, lo que permite probarlo con una referencia distinta. Spark distribuye el trabajo entre sus procesos locales y agrupa resultados en archivos Parquet por lotes. Los manifiestos conectan las tres capas sin duplicar los replays originales. Esta separación permite cambiar un experimento sin alterar la fuente canónica.

### 03:20–04:10 — Decodificación y relojes

Visual: Eventos especiales y anomalías preservados. Gráfica real: `raw_intervals.png`.

Los replays contienen deltas temporales irregulares, coordenadas y máscaras de pulsación. El decodificador conserva el ordinal raw, los marcadores iniciales y el evento final de semilla. Los marcadores iniciales avanzan el reloj raw; la semilla no representa una pulsación. Sumar únicamente los eventos devueltos por una librería podía perder un desplazamiento temporal importante. Por eso se guardan ambos relojes y su diferencia. También permanecen los deltas cero o negativos y las coordenadas fuera del campo, acompañados de indicadores de calidad. No se recortan posiciones ni se reordenan eventos silenciosamente. La gráfica muestra una distribución medida de intervalos, incluyendo la necesidad de identificar excepciones.

### 04:10–05:00 — Integridad e incrementalidad

Visual: Hashes separados · commits verificados. Gráfica real: `quality.png`.

La identidad de una fuente usa SHA doscientos cincuenta y seis del contenido. Se mantienen separados el MD cinco del archivo, los hashes del índice y de la cabecera, y los modificadores de ambas fuentes. Una discrepancia no se corrige sin evidencia. Cada lote se escribe primero en staging, se verifica al volver a leer y se publica mediante un manifiesto con checksums y renombrado. Las unidades confirmadas pueden reutilizarse aunque cambie la selección. Una interrupción previa a publicar no convierte los archivos parciales en resultados válidos. Los archivos incompatibles se registran como errores y no impiden procesar las demás fuentes. Los contadores distinguen intentos, éxitos y reutilización.

### 05:00–05:50 — Ejecución observada

Visual: 1,000 replays · 11,515,904 eventos raw. Gráfica real: `trajectory.png`.

La ejecución de telemetría seleccionó 1000 replays y produjo 11515904 eventos raw efectivos. El experimento Gold y los modelos usan 100 replays, no necesariamente toda esa telemetría. Estos conteos proceden del manifiesto de la ejecución, no de una estimación del corpus completo. Los bytes originales verificados se distinguen de los bytes decodificados nuevos. El tamaño físico de Parquet puede incluir otros replays cuando se reutilizan lotes compartidos, por lo que el lector aplica el alcance exacto de la selección. La trayectoria mostrada proviene de resultados reales de Spark y no de un ejemplo dibujado a mano. Su forma describe movimiento observado; por sí sola no diagnostica habilidad ni explica la intención del jugador.

### 05:50–06:40 — Gold causal y separación

Visual: Horizonte 32 ms · 100,000 ejemplos. Gráfica real: `speed.png`.

El experimento predice posición del cursor a un horizonte de 32 milisegundos. Las características utilizan únicamente el presente y el pasado: desplazamientos recientes, velocidades, intervalos y estado de pulsaciones. Las etiquetas futuras pueden interpolarse solo dentro del segmento válido y bajo límites temporales explícitos. Las ventanas no atraviesan discontinuidades ni intervalos no positivos. La asignación entre entrenamiento, validación y prueba se persiste por replay antes de construir ventanas. En esta ejecución hay 100000 ejemplos, con un límite de mil por replay. La separación impide compartir frames del mismo replay entre particiones, aunque no garantiza generalización a jugadores o mapas totalmente desconocidos.

### 06:40–07:30 — Modelos y comparación

Visual: Persistencia · velocidad constante · regresión lineal. Gráfica real: `models.png`.

Se implementan dos referencias sencillas. Persistencia mantiene la posición actual; velocidad constante extrapola el último movimiento observado. El modelo aprendido utiliza dos regresiones lineales de Spark MLlib, una para la componente horizontal y otra para la vertical. El ajuste se realiza exclusivamente con entrenamiento. Las tres alternativas se comparan sobre exactamente las mismas observaciones evaluables, de modo que la cobertura no favorezca artificialmente a una. Se reportan errores por eje, error euclidiano, raíz del error cuadrático espacial, percentil noventa y cinco y agregados por replay. Un resultado mejor en esta muestra no prueba que la regresión sea superior en cualquier jugador, modificador o patrón.

### 07:30–08:20 — Resultados reales de prueba

Visual: Euclidiano medio: LR 14,89 · VC 15,92 · P 25,42. Gráfica real: `models.png`.

En prueba se evaluaron 15000 observaciones de 15 replays. El error euclidiano medio fue 14,89 unidades para regresión lineal, 15,92 para velocidad constante y 25,42 para persistencia. En este subconjunto la regresión mejora ambas referencias bajo el protocolo fijado. Las unidades son coordenadas del campo de juego, no puntos de puntuación ni porcentaje de habilidad. Las métricas macro por replay complementan las métricas micro por observación. La distribución de errores y su cola también importan: un promedio favorable no elimina errores grandes. Estos números describen esta selección y horizonte; no autorizan recomendaciones personalizadas ni conclusiones causales sobre el rendimiento humano.

### 08:20–09:10 — Validación y escalamiento

Visual: Medir antes de ampliar el corpus. Gráfica real: `silver_volume.png`.

La validación automatizada y los informes independientes se incluyen por separado; este video no inventa un conteo actualizado de pruebas. Se contrastó el lector de replays con una implementación independiente y se probaron casos corruptos, truncados, relojes especiales, recuperación e incrementalidad. La matriz de benchmarks se entrega por separado cuando termina; aquí no se atribuyen tiempos ni mejoras a experimentos que no están en el manifiesto utilizado. El tiempo total observado puede incluir reutilización, entrenamiento y gráficos; no debe confundirse con el rendimiento de decodificar fuentes nuevas. Escalar requiere medir bytes, frames, archivos Parquet, memoria, tiempo y cobertura acumulada. Un subconjunto mayor de Silver no obliga a construir Gold o entrenar sobre todos sus frames. La prioridad es completar y validar el recorrido antes de optimizar.

### 09:10–10:00 — Entrega y límites

Visual: Código + informe + notebook + evidencia. Lámina de texto.

La entrega incluye código reproducible, configuración, documentación de contratos y decisiones, pruebas, resultados, visualizaciones y este video. El repositorio permite entender y repetir el procedimiento con acceso autorizado al dataset; no redistribuye los replays originales. La demostración cumple ingesta, procesamiento, almacenamiento, modelo y visualización sobre datos reales. El corpus completo no se presenta como decodificado y los resultados no se extrapolan sin mediciones. Quedan como trabajo futuro la asociación más profunda con mapas, la segmentación de patrones y los perfiles longitudinales. Para esta versión, el resultado central es una base trazable, incremental y comprobable que transforma archivos raw en un experimento predictivo evaluado.

Total de palabras pronunciadas en este snapshot sin anexos opcionales: 1261.
