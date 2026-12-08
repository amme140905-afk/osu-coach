# Plan de entrega v0.1 — estado y dependencias

Actualización: 2026-12-07, America/Mexico_City. Entrega universitaria: 2026-12-08;
la hora límite exacta no se ha proporcionado. Etapa 2 de software completada:
el entorno, pipeline, entrenamiento en muestra y evaluación ya funcionan.
El corpus completo no se ha procesado y no constituye un volumen mínimo de la rúbrica.

Prioridad: correctitud → recorrido completo → reproducibilidad → rúbrica → escala →
optimizaciones. Mantener Python/osrparse/PySpark local/Parquet y notebooks. Fuera de
alcance: UI/API, usuarios, redes profundas, diagnóstico personalizado y recomendaciones.

## Hitos y aceptación actual

| Hito | Estado | Evidencia / aceptación |
| --- | --- | --- |
| 0 — Discovery y diseño | Completado | Índice 381,570 filas/42 columnas,381,650 OSR/NPY y 58,058 OSU; inspección acotada y lector independiente; [informe](dataset_discovery.md) |
| 1 — Entorno, recursos y smoke | Completado; workaround I/O aplicado | Python 3.12.3, Java 11, PySpark 3.5.7; SQL/Parquet/MLlib smoke real; configuración central y reservas 3 GiB internos/20 GiB externos; disco externo probado y bloqueo bajo carga documentado en [ADR0008](decisions/0008-storage-workaround.md) |
| 2 — Bronze/Silver | Implementado y ejecutado | Índice completo Bronze con 39 campos fuente+versión; decoder sin Spark preserva raw/especiales/relojes/hash/mods; StructType y Parquet; errores por fuente y límites explícitos |
| 3 — Incremental/recuperación | PASS en integración sintética | A→A+B reutiliza A; repetición no crea nuevos frames; fallo tras escritura no publica parcial; recuperación y corrupción verificadas; [evidencia](validation/incremental_integration.json) |
| 4 — Gold causal | Implementado y auditado 24/100 | Split persistido antes de ventanas, segmentos,17features, h32ms, bracket<=50ms ycapdeterminista; [auditoría100](validation/stage2_100_audit.json) |
| 5 — E2E, modelos y figuras | PASS 24/100 | Persistencia, velocidad constante y dos regresiones Spark ML ajustadas solo en train; métricas micro/macro/p95; mismas observaciones;24,000 y 100,000 ejemplos Gold |
| 6 — Silver 1,000 | Ejecutado | 1,000 correctos/0 fallos;11,515,904 eventos raw; sin Gold/modelos de 1,000; alcance 0.2620% del corpus OSR |
| 7 — Validación independiente | PASS de alcance declarado | 50 pruebas unitarias;135 checks de 24 y141 checks de 100; integridad/causalidad/splits/métricas contrastados. No acredita corpus completo |
| 8 — Benchmarks | 9/9 PASS, auditoría independiente PASS | Nueve casos 24/100/1,000 × local[1]/[2]/[4], una repetición;450 Parquet/1,015,682,574 bytes auditados;[método](benchmarks/README.md) |
| 9 — Notebook limpio | Notebook 01 Spark PASS 5 celdas/0 errores/11 PNG;02 offline PASS 8/0/11 | Notebook corre con kernel del entorno y variables config/evaluation; conserva outputs agregados reales sin PII; figuras y tablas coinciden con manifiestos |
| 10 — Informe y repositorio | Entregados | Código y evidencia sanitizados, sin agentes ni coautorías automáticas; informe y notebooks; video a cargo del autor |
| 11 — Escala adicional | Condicionada, no obligatoria | Solo tras benchmarks/presupuesto/plazo viable; no generarGold ni entrenar sobre todoSilver por obligación |

El [informe técnico](technical_report.md) mantiene resultados medidos24/100/1,000.
La auditoría final de 100 completó 141 checks PASS. La de 1,000 tiene alcance Silver
acotado: 26 checks; no incluye Gold ni modelos.

## Secuencia completada y responsabilidad de exposición

1. Matriz de benchmarks completada9/9 y auditada:integrar resultados/limitaciones
   sin afirmar varianza con una repetición, ni comparar NTFS externo con destino
   interno como si fueran condiciones iguales. Ver [benchmarks](benchmarks/README.md).
2. Recuperación E2E 100 local completada: 60.058 s,100/100 Silver reutilizados,
   cero frames nuevos y 36,363,956 bytes Silver de 100 unidades exactas.
   [Auditoría final](validation/delivery100_audit.json): 141 checks PASS.
3. Notebooks finalizados:01 Spark5 celdas/0 errores/11 PNG;02 offline8 celdas/0 errores/11 PNG.
   Evidencia agregada en results/notebook_execution.json y results/figures.
4. Código publicado en [GitHub](https://github.com/amme140905-afk/osu-coach),
   con CI y exportación sanitizada sin agentes ni datos originales.
5. La exposición en video la graba el autor del proyecto; queda fuera de este
   paquete y del trabajo de implementación. El corpus completo sigue siendo opcional.

## Recursos y condiciones de parada

Rutas centrales disjuntas de originales; source nunca se borra/modifica. El disco
externo amplía espacio y elimina el bloqueo inicial de 4.7 GB, pero se observó bloqueo
NTFS bajo carga. Mantener Hadoop LocalFileSystem compatible con model.load,
sidecarsCRC desactivados y SHA-256 explícitos; scratch interno opcional protegido
contra symlinks. No añadir tecnologías para resolver un cuello de botella sin medir.

Decoder: máximo 2 MiB fuente,32 MiB payload expandido y64 MiB memoria LZMA por archivo según
configuración final. Los límites producen error trazable, no truncado silencioso.
Gold usa máximo 1,000 ejemplos por replay y no altera Silver. Revalidar presupuesto de
RAM/disco antes de cada trabajo; un replay muy grande sigue siendo unidad de memoria.
Un único job intensivo posee el lock. Mantener reservas 3 GiB/20 GiB en discos respectivos.

Reducir volumen, optimizaciones y enriquecimientoOSU si comprometen la fecha;
conservar correctitud, pruebas, alcance honesto y reproducción. El full exige presupuesto
real de duración/expansión y no se inicia si amenaza la entrega.

## Historia y versiones futuras

El [dictamenDiscovery](dataset_discovery.md) y los ADR0001–0006 son documentos
históricos del estado previo: sus frases «no instalado/no entrenar» describen aquella
etapa. El estado vigente es este plan, la arquitectura implementada y ADR0007/0008.
No anticipar autosupervisión, modelos de diagnóstico, perfiles longitudinales ni
recomendaciones; preservar unidades, linaje, versiones y módulos para permitirlas después.

Auditoría adicional: Silver 1,000 pasó 26 checks independientes
([evidencia](validation/stage2_1000_audit.json)); no incluye Gold/modelos porque
no se generaron para ese alcance. La integración reforzada pasó en 15.111 s.

Actualización de cierre:recuperación E2E 100 local auditada 141 checks PASS;
notebook 01 Spark PASS 5 celdas/0 errores/11 PNG mediante scripts/execute_notebook.py
(--config,--evaluation,--output). Video de exposición a cargo del autor del proyecto; no se incluye en el paquete.

Notebooks verificados: 01 Spark, 5 celdas/0 errores/11 PNG; 02 offline, 8 celdas/0 errores/11 PNG.
Evidencia: [notebook_execution.json](../results/notebook_execution.json).
El video de exposición lo graba el autor del proyecto y queda fuera de esta entrega de software.
