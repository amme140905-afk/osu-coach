# ADR-0003 — Baseline causal

Estado: propuesta para revisión, 2026-12-07.

Contexto: predecir cursor debe tener una definición medible sin usar el futuro
como entrada ni ventanas del mismo replay repartidas entre train y test.
Decisión propuesta: x/y a horizonte fijo h, persistencia y velocidad constante
como referencias, regresión lineal por eje en Spark ML. Congelar h, gaps y split
antes de entrenar, tras examinar la cadencia real. Agrupar por jugador si es fiable;
registrar solapamiento por mapa y limitar las afirmaciones de generalización.
Alternativa: siguiente frame depende de cadencia irregular y cambia el horizonte;
redes profundas están fuera de alcance.
Consecuencias: pérdida de algunos ejemplos por huecos; cobertura reportada junto al
error. No requerir una mejora artificial para aceptar una evaluación correcta.
Aceptación: protocolo congelado y auditoría de fugas antes de entrenar en el hito5 del plan actualizado.
