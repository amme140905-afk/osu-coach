# Plan de entrega v0.1 — estado y dependencias

Actualización: 2026-12-07, America/Mexico_City. Entrega universitaria: 2026-12-08;
la hora límite exacta no se ha proporcionado. Etapa 2 está autorizada y ejecutándose:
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
| 8 — Benchmarks | Pendiente | Nueve casos 24/100/1,000×local[1]/[2]/[4], una repetición cada uno; manifiestos fijos, contadores, tiempos, bytes, recursos y equivalencia lógica; sin jobs competidores |
| 9 — Notebook limpio | Pendiente ejecución final | Notebook corre con kernel del entorno y variables config/evaluation; conserva outputs agregados reales sin PII; figuras y tablas coinciden con manifiestos |
| 10 — Informe, repo y video | En preparación | Export público limpio; publicación del nuevo repo en curso; informe con alcance/limitaciones; video 600 s con demostración verificable |
| 11 — Escala adicional | Condicionada, no obligatoria | Solo tras benchmarks/presupuesto/plazo viable; no generarGold ni entrenar sobre todoSilver por obligación |

El [informe técnico](technical_report.md) mantiene resultados medidos24/100/1,000.
La auditoría de 100 completó141 checksPASS. No llamar pendiente a esta auditoría en
la entrega final; tampoco presentar esos checks como validación completa de 1,000.

## Trabajo restante por prioridad

1. Ejecutar matriz de benchmarks acotada en destino local temporal (~1GB), con
   local[1]/[2]/[4] para24/100/1,000. La producción permanece en disco externo.
   El cambio de destino se declara: no comparar tiempos como si el I/O fuera idéntico.
2. Verificar igualdad lógica/conteos entre niveles y publicar resumen agregado con
   alcance de nuevas unidades/reutilización, bytes físicos medidos y parámetros.
   Una repetición es evidencia exploratoria, no estimación robusta de variabilidad.
3. Ejecutar notebook desde kernel limpio sobre un evaluation.json confirmado y la
   configuración final. Guardar figuras/tablas agregadas y confirmar ausencia de PII.
4. Sincronizar README/informe/roadmap con los resultados finales; exportar código,
   dependencias y documentos sanitizados, excluyendo configuración local, coordinación,
   dataset, Parquet, entornos e historial no deseado. Verificar enlaces en el clon.
5. Publicar repositorio preparado y registrar su enlace real. Producir video de 600 s:
   problema/dataset, arquitectura, demostraciónSparkParquet, ML/evaluación, pruebas,
   benchmarks, reproducción y limitaciones. No declarar el video terminado sin archivo.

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
