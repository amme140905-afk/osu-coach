# osu! Coach — v0.1 Data Engine

Motor batch reproducible para convertir replays OSR en telemetría espaciotemporal,
Parquet y un baseline causal de movimiento del cursor con Apache Spark.
Entrega universitaria: **8 de diciembre de 2026**.

**Cierre definitivo:** solo almacenamiento interno y evidencia existente. Sin nuevas
corridas, entrenamiento o acceso al HDD externo. Corpus inventariado: **31.51 GB**;
índice completo: **381,570 partidas**; Silver histórico: **1,000 replays**;
experimento interno auditado: **100 replays**. Los resultados externos no se
presentan como actualmente verificables.

[Informe definitivo](docs/technical_report.md) ·
[Referencia técnica y entrega](docs/delivery_reference.md) ·
[Procedencia/adquisición del dataset](docs/dataset_acquisition.md)

**Implementado y ejecutado:** Bronze del índice completo; recorridos Silver → Gold
→ entrenamiento/evaluación → figuras con 24 y 100 replays; Silver con 1,000 replays.
El corpus completo no se ha decodificado. Spark funciona en modo local, sin clúster
físico distribuido. Auditoría independiente de 100: **141 checks PASS**; suite unitaria: **50 PASS**.
Benchmarks: **9/9 casos PASS**, con auditoría independiente de 450 archivos Parquet.
Notebooks completos: 01 Spark **5 celdas/0 errores/11 PNG**, 02 offline
**8 celdas/0 errores/11 PNG**. Recuperación E2E 100 local completada y auditada
141 checks PASS. [Evidencia notebook](results/notebook_execution.json).
CI verificada en un entorno limpio. El video de exposición lo graba el autor del
proyecto; este paquete incluye código, informe, notebooks y figuras, sin video ni
herramientas para generarlo.

## Resultados medidos

| Ejecución | Replays correctos/fallidos | Eventos raw | Gold | Tiempo total |
| --- | ---: | ---: | ---: | ---: |
| Discovery 24, recorrido completo | 24/0 | 244,711 | 24,000 ejemplos | 31.316 s |
| Primeros 100, recorrido completo | 100/0 | 1,276,801 | 100,000 ejemplos | 68.998 s |
| Primeros 1,000, Silver solamente | 1,000/0 | 11,515,904 | No generado | 119.276 s |

Test de 100: 15,000 ejemplos pertenecientes a 15 replays; mismas observaciones para
los tres modelos. Error euclídeo medio: persistencia 25.421, velocidad constante 15.924,
regresión 14.892. RMSE espacial: 37.043/27.109/22.871 respectivamente. Son resultados
de subconjuntos reproducibles, no una promesa de generalización o superioridad.
La evaluación separa train/validation/test por replay; no por jugador estable.

[Informe técnico](docs/technical_report.md) · [Arquitectura](docs/architecture.md) ·
[Contratos](docs/data_contracts.md) · [Discovery](docs/dataset_discovery.md) ·
[Validación](docs/validation/stage2_validation.md) ·
[Auditoría100](docs/validation/stage2_100_audit.json) ·
[Benchmarks 9 casos](docs/benchmarks/README.md)

## Requisitos y configuración

Entorno verificado: Python 3.12.3, Java 11, PySpark 3.5.7, osrparse 7.0.1. Parquet es el
almacenamiento analítico. NumPy/Matplotlib/Jupyter realizan análisis y visualización.
setuptools 75.8.0 resuelve compatibilidad ML con Python 3.12.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install --no-cache-dir -r requirements-lock.txt
cp configs/example.toml configs/local.toml
```

Editar `configs/local.toml`: `paths.input` apunta al dataset descomprimido y
`paths.output` a un directorio existente, escribible y separado. El dataset debe
contener index.csv, replays/osr y los directorios inventariados. No se descarga ni
se redistribuye aquí. Fuente: [o!rdr osu standard replay dump en Kaggle](https://www.kaggle.com/datasets/skihikingkevin/ordr-replay-dump),
CC0 declarado por el publicador. Ver [adquisición](docs/dataset_acquisition.md).

La configuración centraliza recursos Spark, límites de decodificación, batch,
semillas, ventanas y reservas de 3 GiB internos/20 GiB externos. Las rutas de negocio
no están fijadas al equipo. Mantener el dataset inmutable. Un único job intensivo
adquiere lock. La configuración Hadoop global no debe redirigir los jobs a HDFS;
el runtime usa filesystem local explícito. Consulte [configuración](configs/README.md).

El almacenamiento externo queda excluido de la entrega por inconsistencias NTFS.
Su recuperación se pospone. Los artefactos internos finales y las evidencias
agregadas permiten revisar el trabajo sin utilizarlo.

## Demostración de cierre sin nuevos experimentos

Desde la raíz del clon, consultar `docs/technical_report.md`, las once figuras
experimentales y el diagrama en `results/figures/`, y los notebooks publicados.
Para mostrar la tabla guardada sin Spark, descarga ni entrenamiento:

```bash
python3 -c 'import json; d=json.load(open("results/summary.json")); print(json.dumps(d["models_test"], indent=2))'
python3 scripts/validate_scaffold.py
```

Para la revisión interactiva de agregados ya disponibles:

```bash
.venv/bin/jupyter notebook notebooks/02_results_review.ipynb
```

El notebook 02 lee únicamente JSON/PNG incluidos. Los siguientes comandos se
conservan como documentación de **reproducción futura**; no se ejecutan para el
cierre y producen salidas nuevas. Nunca apuntar a resultados ya auditados.

## Reproducir el pipeline

Desde la raíz del repositorio:

```bash
.venv/bin/python scripts/smoke_spark.py --config configs/local.toml
.venv/bin/python scripts/run_pipeline.py --config configs/local.toml --selection discovery --size 24 --experiment discovery24 --threads 2
.venv/bin/python scripts/run_pipeline.py --config configs/local.toml --selection first --size 100 --experiment first100 --threads 2
.venv/bin/python scripts/run_pipeline.py --config configs/local.toml --selection first --size 1000 --experiment silver1000 --threads 2 --silver-only
```

Ejecutar secuencialmente. Discovery selecciona las 24 filas documentadas por cobertura
de mods; `first` usa un prefijo del índice, no una muestra aleatoria. Cada ejecución
escribe un informe en `$OUTPUT_ROOT/reports/runs` y actualiza
`$OUTPUT_ROOT/control/latest_run.json`. Los snapshots conservan fuentes/alcance,
checksums, recursos, tiempos, errores y contadores efectivos.

Bronze conserva 39 columnas del índice más versión, sin nombres/resúmenes/URL;
el CSV original de 42 columnas permanece intacto. Silver preserva inicializadores,
RNG, ordinales, relojes y anomalías. Gold persiste el split antes de ventanas,
respeta discontinuidades y limita ejemplos por replay. Los modelos ajustan train.
La reejecución reutiliza commits íntegros, sin publicar staging incompleto.

## Validar y visualizar

```bash
.venv/bin/python -m unittest discover -s tests/unit -v
python3 scripts/validate_scaffold.py
.venv/bin/python scripts/validation/audit_pipeline.py --config configs/local.toml --run "$RUN_REPORT" --output "$AUDIT_REPORT"
```

`RUN_REPORT` es el JSON de una ejecución confirmada, no un archivo Parquet.
La auditoría compara contenido, claves, causalidad/splits, métricas y fuentes con
lectores independientes. Una validación incompleta o bloqueada no se declara PASS.

El notebook offline ejecutado [02_results_review.ipynb](notebooks/02_results_review.ipynb)
revisa evidencia agregada sin depender de NTFS. Para regenerar EDA Spark con
`notebooks/01_data_engine_results.ipynb`, usar el ejecutor reproducible del entorno:

```bash
.venv/bin/python scripts/execute_notebook.py --config configs/local.toml --evaluation "$EVALUATION_JSON" --output "$OUTPUT_NOTEBOOK"
```

El ejecutor usa el kernel del entorno, variables de configuración/evaluación y guarda
un notebook nuevo fuera del dataset. No sobrescribe evidencia existente. También
puede ejecutarse manualmente definiendo OSU_COACH_CONFIG y OSU_COACH_EVALUATION.
Alternativa para generar PNG:

```bash
.venv/bin/python scripts/ml/create_report.py --config configs/local.toml --evaluation "$EVALUATION_JSON"
```

El notebook lee resultados Spark y genera distribuciones temporales, velocidad,
desplazamiento, anomalías, trayectoria acotada, modelos, volúmenes y cobertura.
Los benchmarks se muestran únicamente si existe evidencia medida; no se inventan.

## Alcance y estructura

- `src/osu_coach/`: configuración/runtime, contratos, decoder, ingesta, commits,
  features, baselines y reportes.
- `scripts/`: ejecución, Discovery y auditoría independiente.
- `tests/unit/`: fixtures sintéticos y pruebas de referencia.
- `notebooks/`: análisis reproducible, sin originales ni nombres de jugadores.
- `docs/`: arquitectura, contratos, informes y evidencia pequeña sanitizada.
- `configs/example.toml`: perfil portable; el perfil local se excluye de publicación.

No incluye web/API, usuarios, redes profundas ni recomendaciones. OSU/beatmaps y
alineación avanzada son secundarios; NPY no se usa porque sus columnas no fueron
validadas. Se prioriza correctitud, recorrido completo, reproducción y rúbrica antes
de optimización o escala. La exposición de diez minutos la graba el autor del proyecto.

## Benchmarks y límites de escala

Nueve casos Silver de 24/100/1,000 replays con 1/2/4 hilos y particiones, una repetición
por celda. Para 1,000, tiempos169.255/139.971/97.358 s y throughput5.908/7.144/10.271
replays/s. La selección es primer N; caché probablemente caliente, orden fijo y JIT
no controlados. El cronómetro excluye startup y comparación final; RSS incluye
comparación y puede contar páginas compartidas más de una vez. Benchmark/scratch
internos difieren de producción externa NTFS. No es evidencia de clúster físico
ni una medición repetida de varianza.

La extrapolación por cantidad de archivos sugiere 10.3–17.9 h para Silver completo
y ~111 GiB a 2 hilos, solo orden de magnitud del prefijo observado, no presupuesto ni
obligación de full. Ver [tabla, método y auditoría](docs/benchmarks/README.md).
Código y evidencia final publicados en
[amme140905-afk/osu-coach](https://github.com/amme140905-afk/osu-coach), con CI PASS.

Recuperación local de entrega:100 replays,100,000 ejemplos Gold, train/validation/test
72/13/15 replays,36,363,956 bytes Silver de 100 unidades exactas. El error euclídeo test
regresión es 14.891854269147; coincide con el histórico dentro de 1e-11.
[Auditoría final de entrega:141 checks PASS](docs/validation/delivery100_audit.json).
Esto no resuelve NTFS general:los artefactos finales ya no dependen de ese volumen.

## Evidencia visual y revisión sin dataset

[Comparación de modelos](results/figures/models.png) ·
[Benchmarks medidos](results/figures/benchmarks.png) ·
[Resumen agregado](results/summary.json). Las figuras no incluyen nombres de jugadores.

Para revisar sin descargar el dataset, abrir
[02_results_review.ipynb](notebooks/02_results_review.ipynb) y ejecutar desde la raíz
del clon con el entorno fijado. Consume exclusivamente results/summary.json,
benchmarks agregados y PNG incluidos; no inicia Spark ni entrena. Su ejecución
verificada produjo 8 celdas, 0 errores y 11 PNG. El notebook 01 ejecutó Spark sobre la
recuperación local auditada de 100, sin lecturas del volumen externo ni nuevo
entrenamiento;5 celdas, 0 errores y 11 PNG.
