# Diseño ML v0.1 — trayectoria causal y evaluación

Estado: propuesta de Discovery del 2026-12-07; sin entrenamiento, features masivas
ni ejecución Spark. El Lead reasignó temporalmente este turno de Architect a ML
Engineer por el límite real de tres agentes hijos concurrentes. Entrega: 2026-12-08.

## Evidencia disponible y límites

Se leyeron únicamente [inventario](../data/discovery_inventory.json),
[muestra decodificada](../data/decoded_sample.json) y código local osrparse 7.0.1;
no se abrieron originales ni se repitió decodificación. La muestra intencional toma
las primeras apariciones de 24 máscaras de mods del índice; no estima prevalencias.
Los 24 OSR decodifican, todos modo 0, 1,371,241 bytes de entrada y 244,639 eventos
osrparse. Cadencia global observada: p50 16 ms, p95 26 ms; 23 deltas negativos,
361 ceros, 2,831 posiciones fuera del rectángulo nominal y ninguna x/y no finita.
Estos conteos solo describen esta muestra. No prueban que el resto sea válido.

osrparse omite los dos eventos iniciales cuando x=256,y=-500 y el último RNG con
dt=-12345. Diferencias entre suma de deltas raw no RNG y lista osrparse van de -1
hasta 34,798 ms. Acumular solo replay_data pierde origen temporal. Los deltas
negativos posteriores existen; no ordenar datos por timestamp para ocultarlos.

El índice replayHash coincide con MD5 de bytes OSR en 24/24, pero con el hash del
header en 0/24. BeatmapHash coincide con header y MD5 de mapa en 24/24; esto no
prueba cobertura global de hashes. Cuatro mods difieren; la diferencia bit 512 es
Nightcore según osrparse, pero la causa del índice y su normalización quedan
pendientes. Usar mods del header y preservar ambos sin corregir automáticamente.

Los NPY son derivados de semántica no validada; dos headers observados tienen
float32 y cinco columnas, una muestra vacía. No usarlos como ground truth ni
sustituir OSR. Métricas de score, accuracy, combo, fallos y resúmenes del índice
pueden incluir todo el replay y anomalías; quedan fuera de inputs del baseline.

## Representación de eventos y trayectorias

Silver preserva identidad SHA-256 de OSR, raw_event_index, decoder_event_index
nullable, dt_raw_ms, x/y originales, keys_raw, frame_kind, flags y versión de reloj.
Mantener inicializadores/RNG trazables; RNG no es tiempo ni pulsación. Acumular
raw no RNG en orden original para obtener un reloj grabado provisional y guardar
su política/offset. No llamarlo reloj de mapa ni tiempo normalizado por mods.
El baseline usa diferencias de este reloj dentro de segmentos crecientes;
no necesita alinear OSU. No reescalar DT/HT ni invertir HR sin verificación adicional.

Propuesta conservadora para el primer recorrido:

- Preservar todos los eventos en Silver. Para Gold, cortar segmento ante evento
  especial, x/y no finita, dt<=0 o gap>100 ms. El siguiente evento válido inicia
  segmento sin derivadas iniciales. Contabilizar cada exclusión por motivo primario.
- No recortar coordenadas fuera de [0,512]x[0,384]; conservar y marcar. Estar fuera
  no demuestra corrupción ni fallo del jugador. Separar métricas por flag cuando
  haya suficiente soporte. No convertir unidades a píxeles de pantalla.
- `segment_id` determinista por replay/política; ventanas y targets nunca cruzan
  segmentos. `anchor_raw_event_index` conserva linaje exacto, aunque tiempos repitan.
- Mantener salida irregular. No imponer tasa uniforme ni interpolar historia con
  el siguiente frame. Se perderá cobertura; medirla antes de relajar reglas.

El umbral 100 ms es propuesto para muestra, no resultado optimizado ni propiedad
verificada del formato. Cortar dt=0 es conservador: conserva su evento en Silver,
pero evita adjudicar velocidad a desplazamientos de duración cero. Una política
más permisiva necesitaría fixtures para grupos de igual tiempo y nuevos resultados.

## Pulsaciones: estado y transiciones observadas

osrparse `utils.py` define en standard M1=1, M2=2, K1=4, K2=8 y SMOKE=16.
La muestra de 24 contiene máscaras 0,1,2,5,10,11,15,16,17,26; el extremo
mayor agrega 4,8,20,24 sin mousebit en 178,721 eventos. No es un fallo ni una
restricción válida exigir M1/M2 cuando K1/K2 están presentes. Derivar cinco booleanos por
AND bit a bit y conservar máscara/unknown_bits. No tratar el entero como categoría
ordinal ni contar 5 como cinco clicks. K1/M1 y K2/M2 pueden coexistir; no asumir
inputs físicos independientes ni sumar sus edges para medir clicks humanos.

Dentro de un segmento: pressed_bits = current & ~previous y released_bits =
previous & ~current, limitados a bits conocidos. Son transiciones entre estados
observados; no equivalen a timestamps físicos exactos ni a aciertos de hit objects.
En el primer evento del segmento el estado previo es desconocido: edges son null,
no una pulsación inventada desde cero. Nunca usar RNG keys como botones. Smoke se
reporta separado de acciones de juego. Guardar eventos de pulsación como vista del
estado con linaje; no fabricar input events entre frames.

## Features confiables y aplazadas

Primer vector propuesto `cursor_history_v1`, con orden fijo:
`x_t, y_t, dx_last, dy_last, dt_last_ms, vx_last, vy_last,
 dx_prev, dy_prev, dt_prev_ms, vx_prev, vy_prev,
 m1_down, m2_down, k1_down, k2_down, smoke_down`.

Requiere tres observaciones válidas en un mismo segmento, historia máxima 100 ms,
deltas estrictamente positivos y todos los términos finitos. Velocidad es unidades
de coordenada por ms. Todo se calcula con eventos raw ordinal <= ancla. Excluir
anchors sin historia suficiente en vez de imputarlos usando futuro. Esta primera
versión no necesita aceleración, agregados de replay ni parámetros aprendidos.
Agregar aceleración/curvatura/pulsación por ventana solo si mejora verificable o
EDA lo requiere, con nuevas versiones y pruebas de fórmulas.

Mods/header y quality flags se conservan para estratificar; inicialmente no entran
al vector. OSU aporta potencialmente objetos/tiempos, pero hit distance, hit timing,
sliders y etiquetas de patrón requieren parseo/alineación verificados. Se aplazan
para no bloquear el cursor baseline. player_key, hashes, nombres, IDs, score,
accuracy, combo, duración final, BPM derivado y NPY quedan excluidos del vector.

## Target a horizonte fijo e irregularidad

Propuesta para el primer piloto: h=32 ms en reloj grabado, historia máxima=100 ms,
gap máximo entre observaciones=100 ms y gap máximo del bracket de label=50 ms.
Congelar estos parámetros antes de entrenar; cobertura real aún no calculada.
32 ms equivale aproximadamente a dos intervalos medianos de esta muestra y evita
que el objetivo sea «siguiente frame», cuyo horizonte cambia por cadencia/mods.
No afirmar equivalencia a 32 ms de tiempo real o mapa entre distintos mods.

Para ancla t, definir u=t+32. Dentro del mismo segmento/replay/split:
si existe frame exactamente en u, su x/y es el label; si no, usar interpolación
lineal entre las dos observaciones que rodean u, ambas con t_obs>t, bracket<=50 ms
y sin extrapolación. Exigir bracket anterior estrictamente posterior al ancla evita
que el propio valor de ancla domine un target generado en un hueco. Si no hay
bracket válido, excluir target y registrar causa. Se permite futuro únicamente para
construir label. Guardar ambos raw_event_index del bracket, target_time_ms, pesos y
label_policy_version. La interpolación define una trayectoria de referencia, no
un movimiento físico medido entre frames; informar esa limitación.

Gold contiene example_id determinista, replay_id, segment_id, anchor_raw_event_index,
t_anchor_ms, horizon_ms, history_spec_version, ordered features, target_x/y,
target_time_ms, label indices/weights, split y flags. No reutilizar frames del target
para calcular historia ni seleccionar parámetros mediante error de test.

## Split, ajuste y controles contra fuga

Separar antes de construir ventanas y ajustar transformaciones. Manifest de splits
inmutable con semilla `osu-coach-v0.1-20261207` y hash estable de group_key; buckets
0..69 train,70..84 validation,85..99 test. Guardar algoritmo y umbrales; evitar hash
Python dependiente del proceso. SHA-256 de contenido OSR deduplica aliases antes
del split; la misma unidad nunca puede pertenecer a dos particiones.

Preferir group_key=player_key pseudonimizado cuando la identidad del índice se
contraste con header y se documente su alcance: nombre puede cambiar y no es ID de
cuenta verificado. Los seis playerName ausentes del índice no equivalen a seis
jugadores; excluir del split por jugador hasta reconciliar header o limitar el
experimento a split por replay. Usar HMAC local con secreto fuera de Git para claves
persistidas, nunca publicar nombres. Si solo es fiable replay_id, declararlo como
split por replay y restringir afirmación de generalización a replays retenidos.

En un piloto pequeño los buckets pueden dejar una partición sin grupos. Comprobar
mínimos antes de entrenar; si hay menos de tres grupos o una partición vacía, detener
y ampliar muestra o fijar asignación explícita de grupos sin mirar labels. Registrar
el cambio de split. Nunca repartir frames al azar para llenar particiones.

Auditar intersección cero de replay_id y de player_key cuando se usa agrupamiento.
Reportar mapas compartidos entre splits; un split por jugador permite mapas comunes
y no demuestra generalización a mapas nuevos. Deduplicar contenido limita fuga por
aliases, pero no garantiza ausencia de replays casi duplicados o mismo score en
contenidos distintos; reportar riesgo y revisar firmas de header antes de escalar.

Escalado, imputación (si posteriormente necesaria), selección de features y
hiperparámetros se ajustan solo en train. Validación elige configuración; test se
usa una vez al final. No usar columnas globales de rendimiento ni estadísticas
futuras del replay como input. La muestra de Discovery sirve para diseño/formato,
no se presenta como test independiente final.

## Baselines y métricas

Orden de implementación posterior a Silver/Gold validado:

1. Persistencia: x_hat=x_t, y_hat=y_t.
2. Velocidad constante: p_hat=p_t+v_last*h; misma historia causal que el modelo.
   No recortar salida al playfield; reportar error tal como predice.
3. Dos LinearRegression Spark ML, una por eje, con el vector fijo propuesto;
   ajuste/smoke solo después de autorización. Empezar configuración fija y guardar
   versión/regularización/iteraciones, sin búsqueda extensa antes del end-to-end.

Comparar todos sobre idénticos example_id. Para error dx,dy y distancia d:
MAE_x=mean(abs(dx)), MAE_y=mean(abs(dy)), error euclídeo=mean(d),
RMSE espacial=sqrt(mean(dx²+dy²)), p95 de d con método de cuantiles documentado.
Micro agrega ejemplos; macro promedia las métricas por replay para que replays
largos no dominen. Para RMSE macro, calcular RMSE por replay antes de promediar;
reportar también p95 global y media de p95 por replay con nombres distintos.
No denominar RMSE espacial al promedio de RMSE_x/RMSE_y.

Reportar n_replays, n_players si verificables, n_examples, cobertura sobre anchors
candidatos, exclusiones por causa, horizonte real y porcentaje de labels
interpolados/exactos. Estratificar por mods raw, gaps/cadencia y flags fuera de área
si tamaño permite; no extrapolar categorías con pocos ejemplos. Registrar tiempo,
memoria y bytes; throughput no sustituye calidad predictiva.

## Aceptación verificable y dependencia siguiente

- Fixtures de trayectoria inmóvil y lineal prueban persistencia/velocidad y labels;
  fixture irregular demuestra horizonte fijo; dt<=0, gaps, seed y primer estado
  no generan divisiones por cero ni edges inventados.
- Auditoría independiente toma ejemplos y recalcula features desde prefijo raw;
  modificar cualquier evento posterior al ancla no cambia sus features. Target
  puede cambiar solamente cuando se modifica su bracket.
- Claves/splits y configuración se persisten; cero replay compartido y cero jugador
  compartido cuando corresponde; normalizadores no ven validation/test.
- Paridad de labels/features local y Spark sobre fixtures y muestra; precisión
  double y tolerancias explícitas; resultados finitos y cobertura reconciliada.
- Entrenamiento en muestra depende de Silver/Gold y split auditados, presupuesto
  verificado y autorización de esa fase. Benchmarks/optimización esperan el
  recorrido completo con baseline. 4.7 GB libres no soportan proyección completa.

Próxima dependencia: Architect congela esquema raw/clock con Data y Validation;
Data implementa decoder/Silver y piloto Parquet autorizado. Después ML mide cobertura
propuesta en muestra, fija protocolo y ejecuta entrenamiento cuando la fase esté
autorizada; no requiere confirmación redundante si ya existe autorización.
No se ha entrenado, calculado cobertura Gold ni comparado errores en esta etapa.
