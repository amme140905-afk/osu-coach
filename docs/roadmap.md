# Roadmap

Actualización: 7 de diciembre de 2026. Entrega académica: 8 de diciembre de 2026.

## v0.1 — Data Engine implementado; cierre de entrega en curso

- Spark local, OSR con raw/especiales/relojes, Parquet y esquemas versionados operativos.
- Bronze del índice completo; recorridos completos 24/100 con Gold, baselines,
  regresiones Spark ML, evaluación y figuras; Silver 1,000 confirmado. No full corpus.
- Integridad/causalidad/métricas auditadas:135 checks24 y141 checks100;50 pruebas unitarias.
- Incremental, reutilización y recuperación verificados con integración sintética.
- Pendientes: matriz exploratoria 9 casos (24/100/1,000×1/2/4, una repetición),
  ejecución final del notebook, actualización de evidencia y publicación de entrega,
  video de 600 s. [Plan detallado](implementation-plan.md).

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
