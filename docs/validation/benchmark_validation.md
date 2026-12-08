# Validación independiente de benchmarks

**PASS: nueve celdas**, tamaños 24/100/1,000 y Spark local con 1/2/4 hilos,
una repetición por combinación. Evidencia: [benchmark_audit.json](benchmark_audit.json).
La revisión y verificación de bytes se ejecutaron con biblioteca estándar,
sin iniciar Spark ni leer los frames completos al driver.

Se contrastaron snapshots y commits: cada celda intentó exactamente N fuentes,
reutilizó cero, registró cero fallos y confirmó N replays. Los contadores de
eventos y bytes coinciden con resultados por fuente y tamaños reales Parquet.
Las identidades fuente SHA-256 declaradas son iguales entre paralelismos, y los
subconjuntos son prefijos anidados exactos del índice. La auditoría no volvió
a calcular hashes de todos los OSR originales.

La verificación física independiente SHA-256 pasó para **450 archivos Parquet,
1,015,682,574 bytes**, dentro de un presupuesto de 2 GiB. Comprueba integridad
de cada artefacto respecto a su commit; no exige los mismos bytes Parquet entre
particiones distintas. Las sumas xxhash64 declaradas y conteos lógicos son iguales
entre hilos para cada tamaño. xxhash64 es un control parcial no criptográfico
de ocho campos; no se denomina SHA-256 ni prueba igualdad de todos los campos.

| Replays | Tiempo 1 hilo (s) | 2 hilos (s) | 4 hilos (s) | Speedup observado 4/1 |
| ---: | ---: | ---: | ---: | ---: |
| 24 | 7.974 | 4.166 | 3.652 | 2.183 |
| 100 | 17.284 | 15.258 | 17.464 | 0.990 |
| 1,000 | 169.255 | 139.971 | 97.358 | 1.738 |

En 1,000 replays, el mejor tiempo observado equivale a 10.271 replays/s;
eficiencia relativa a un hilo: 43.46% con cuatro hilos. En 100 replays cuatro
hilos fueron ligeramente más lentos que uno; no existe mejora uniforme.
Estos valores son descriptivos, sin estimación de varianza o intervalos.

La muestra benchmark de **24 corresponde a first24**: 299,768 eventos raw y
1,656,877 bytes fuente. Es distinta de Discovery24 (244,711 eventos raw).
first100 contiene 1,276,801 eventos y 7,074,625 bytes; first1000 contiene
11,515,904 eventos y 61,703,929 bytes. No se confunden ambas muestras de 24.

Los ensayos escribieron resultados y scratch en almacenamiento **interno**.
No miden el rendimiento del NTFS externo usado por las capas originales de
producción. El campo histórico `minimum_external_free_bytes` mide aquí el
filesystem interno del ensayo; el mínimo observado fue 11,456,180,224 bytes,
por encima de la reserva de 3 GiB.

Límites de interpretación:

- Caché de fuentes del sistema operativo sin controlar y probablemente caliente;
  orden fijo de ejecuciones y calentamiento JIT pueden influir.
- Se modifican a la vez hilos y particiones de salida. Spark es local en una
  sola máquina; no se demuestra escalamiento de un clúster físico.
- El tiempo incluye selección/hash, decodificación, validación y publicación
  Silver; excluye inicio de sesión Spark y comparación lógica final.
- El monitor RSS incluye esta comparación lógica. Suma RSS del árbol de procesos,
  puede contar páginas compartidas varias veces y muestrea cada 0.5 segundos.
  El máximo observado fue 2,233,954,304 bytes; no es memoria física exclusiva.
- `input_bytes` expresa bytes únicos exitosos, no todo I/O físico: también se
  leen fuentes para comprobar identidad. `dt_sum` incluye el RNG raw y no es
  duración de gameplay. Cambios de particionado pueden cambiar tamaño Parquet.

Reproducción del control, una vez terminada la matriz:

```bash
.venv/bin/python scripts/validation/audit_benchmark.py --benchmark /ruta/benchmark/silver-suite.json --output docs/validation/benchmark_audit.json --verify-parquet-checksums
```

El auditor rechaza matrices incompletas, celdas duplicadas, reuso, fallos,
identidades distintas, discrepancias de contadores, checksums o prefijos no
anidados. El resultado registra SHA-256 del JSON completo de benchmark, sin
incluir rutas personales ni hashes individuales de jugadores/replays.
