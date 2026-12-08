# Roadmap

Actualización: 7 de diciembre de 2026. Entrega académica: 8 de diciembre de 2026.

## v0.1 — Data Engine implementado y validado en subconjuntos

- Spark local, OSR con raw/especiales/relojes, Parquet y esquemas versionados operativos.
- Bronze del índice completo; recorridos completos 24/100 con Gold, baselines,
  regresiones Spark ML, evaluación y figuras; Silver 1,000 confirmado. No full corpus.
- Integridad/causalidad/métricas auditadas:135 checks de 24 y141 checks de 100;50 pruebas unitarias.
- Incremental, reutilización y recuperación verificados con integración sintética.
- Benchmarks 9/9 PASS con auditoría de450 Parquet;una repetición por celda,
  caché probablemente caliente y destino local declarado. [Resultados](benchmarks/README.md).
- Notebook 02 offline PASS 8 celdas/0 errores/11 PNG; código inicial 94 archivos y CI PASS.
- Recuperación E2E 100 local completada 60.058 s y auditada 141 checks PASS.
- Código, informe, benchmarks y notebooks completos; video a cargo del autor.
  [Plan detallado](implementation-plan.md).

La rúbrica exige ingesta, procesamiento, almacenamiento, análisis/modelo y visualización,
además de informe, repo y video; no fija volumen mínimo. Spark opera en una máquina,
no en un clúster físico. El nuevo almacenamiento mejora espacio, pero el workaround
por bloqueoNTFS y las diferencias de destino se declaran al medir rendimiento.

## Escala adicional de v0.1 — condicionada a mediciones

5,000/10,000/50,000/100,000 y corpus completo son objetivos experimentales, no
obligaciones. Proceden solo cuando tiempos, disco y plazo permiten. No es necesario
crear Gold/entrenar sobre todos los eventos Silver. Mapas/hitobjects y alineación
básica son secundarios y no retrasan el cierre del recorrido obligatorio.

## Después de v0.1 — exploración sin implementación comprometida

- Segmentación de patrones y alineación detallada con objetos/timing verificados.
- Representaciones autosupervisadas frente a features manuales.
- Modelos especializados con etiquetas y evaluación de diagnóstico adecuadas.
- Perfiles longitudinales con identidad, consentimiento y análisis de estabilidad.
- Recomendaciones después de validar diagnóstico y utilidad.

Cada ampliación necesita ADR, datos/evaluación apropiados y revisión de alcance.
UI, API y sistemas de usuarios no son entregables ni prerrequisitos de v0.1.

## Compatibilidad futura

Conservar identidades de contenido, ordinales, unidades, relojes, mods, procedencia y
contratos versionados con módulos desacoplados. No crear embeddings, redes, perfiles,
servicios o interfaces vacías anticipadamente. Los ADR previos aEtapa 2 registran
historia; el estado vigente está en [arquitectura](architecture.md),
[contratos](data_contracts.md) y [decisiones](decisions.md).

Auditoría adicional: Silver 1,000 pasó 26 checks independientes
([evidencia](validation/stage2_1000_audit.json)); no incluye Gold/modelos porque
no se generaron para ese alcance. La integración reforzada pasó en 15.111 s.

Notebooks verificados: 01 Spark, 5 celdas/0 errores/11 PNG; 02 offline, 8 celdas/0 errores/11 PNG.
Evidencia: [notebook_execution.json](../results/notebook_execution.json).
El video de exposición lo graba el autor del proyecto y queda fuera de esta entrega de software.
