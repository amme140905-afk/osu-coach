# osu! Coach — v0.1 Data Engine

Motor batch reproducible para convertir replays OSR en telemetría espaciotemporal,
Parquet y un baseline causal de movimiento del cursor con Apache Spark.
Entrega universitaria: **8 de diciembre de 2026**.

**Implementado y ejecutado:** Bronze del índice completo; recorridos Silver → Gold
→ entrenamiento/evaluación → figuras con 24 y 100 replays; Silver con 1,000 replays.
El corpus completo no se ha decodificado. Spark funciona en modo local, sin clúster
físico distribuido. Auditoría independiente de 100: **141 checks PASS**; suite unitaria: **50 PASS**.
Benchmarks comparativos y ejecución final del notebook permanecen pendientes.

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
[Auditoría 100: 141 checks PASS](docs/validation/stage2_100_audit.json)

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
se redistribuye aquí. Licencia/procedencia se documentan antes de redistribuir datos.

La configuración centraliza recursos Spark, límites de decodificación, batch,
semillas, ventanas y reservas de 3 GiB internos/20 GiB externos. Las rutas de negocio
no están fijadas al equipo. Mantener el dataset inmutable. Un único job intensivo
adquiere lock. La configuración Hadoop global no debe redirigir los jobs a HDFS;
el runtime usa filesystem local explícito. Consulte [configuración](configs/README.md).

El almacenamiento externo pasó fsync/rename en prueba acotada, pero bajo carga
posterior se observaron bloqueos de I/O NTFS. Las ejecuciones nuevas deben usar el
perfil de almacenamiento confirmado por el README/runtime final y no asumir que una
prueba pequeña garantiza comportamiento bajo shuffle. No formatear ni borrar datos.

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

Para ejecutar `notebooks/01_data_engine_results.ipynb`, seleccionar el kernel del
entorno y definir `OSU_COACH_CONFIG` y `OSU_COACH_EVALUATION` con rutas a configuración
y evaluation.json. Alternativa para generar PNG:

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
de optimización o escala. La entrega requiere repositorio e informe y un video de
10 minutos; no se declara completado el video por haber terminado el pipeline.
