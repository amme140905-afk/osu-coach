# Benchmarks Silver — nueve casos medidos

Estado:9/9 casos ejecutados y auditoría independiente PASS. Spark local; no clúster
físico. Evidencia agregada [results.json](results.json) y
[auditoría independiente](../validation/benchmark_audit.json).

| Replays | Hilos/particiones | Eventos raw | Silver s | Replays/s | Eventos/s | Parquet bytes | RSS árbol GiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 24 | 1 | 299,768 | 7.974 | 3.010 | 37,592 | 7,093,029 | 0.853 |
| 24 | 2 | 299,768 | 4.166 | 5.761 | 71,951 | 8,380,525 | 1.291 |
| 24 | 4 | 299,768 | 3.652 | 6.571 | 82,075 | 8,570,950 | 1.771 |
| 100 | 1 | 1,276,801 | 17.284 | 5.786 | 73,872 | 29,658,899 | 0.967 |
| 100 | 2 | 1,276,801 | 15.258 | 6.554 | 83,679 | 36,363,956 | 1.334 |
| 100 | 4 | 1,276,801 | 17.464 | 5.726 | 73,112 | 37,314,860 | 1.816 |
| 1,000 | 1 | 11,515,904 | 169.255 | 5.908 | 68,039 | 258,571,340 | 1.247 |
| 1,000 | 2 | 11,515,904 | 139.971 | 7.144 | 82,273 | 311,310,594 | 1.618 |
| 1,000 | 4 | 11,515,904 | 97.358 | 10.271 | 118,284 | 318,418,421 | 2.081 |

## Qué se midió

Selección de los primeros N del índice inmutable; outputs/commits nuevos por celda,
cero fallos y cero unidades reutilizadas. Una repetición por cada 24/100/1,000 × 1/2/4,
en orden fijo:primero 1 hilo, tamaños crecientes; después 2 y 4. La caché de archivos del
sistema operativo no se limpió y probablemente estaba caliente. La JVM/JIT y otros
cachés pueden cambiar según orden. No se estimó varianza ni se controló caché fría.

Silver s incluye selección/hash, decodificación, validación y publicación Parquet.
Excluye startup de sesión y comparación lógica final. Hilos y particiones cambian
juntos:no se atribuye el efecto exclusivamente a CPU. El RSS es suma de procesos
del árbol, puede contar páginas compartidas varias veces y su ventana incluye la
comparación lógica:es un indicador de recursos, no memoria física única ni una
medida con exactamente la misma ventana del cronómetro.

Todos los outputs y scratch de estos benchmarks son internos. Los pilotos previos
24/100/1,000 guardaron producción en NTFS externo; sus tiempos y expansión no son
comparación controlada de almacenamiento. No usar la clave histórica
minimum_external_free_bytes como capacidad de disco externo en esta matriz:midió
el filesystem del ensayo local. La auditoría lo denomina
minimum_trial_filesystem_free_bytes. La reserva y fuente inmutable se mantuvieron.

El caso 24 contiene299,768 eventos raw de un prefijo del índice; la muestra Discovery 24
contiene244,711 y es otra selección. No confundir los dos. El caso 100 tiene
1,276,801 eventos y1,000 tiene 11,515,904; los conteos coinciden entre paralelismos.

## Interpretación y validación

1,000 replays pasa de 169.255 s con 1 hilo a 97.358 s con 4, aproximadamente 1.74×; no escala
linealmente. Para 100,2 hilos (15.258 s) fue más rápido que 4 (17.464 s). Una observación
por celda no permite afirmar diferencias estadísticamente significativas.
El tamaño Parquet cambia con particiones/compresión:258,571,340–318,418,421 bytes
para1,000. Igualdad lógica no exige bytes idénticos.

Se compararon conteos, suma de dt y suma decimal de xxhash64 independiente del
orden. Es un control de equivalencia, no prueba criptográfica de igualdad de todas
las filas. Adicionalmente, la auditoría verificó9 celdas,450 archivos Parquet y
1,015,682,574 bytes mediante manifests/checksums, en 0.85 s. No adjudicar ese tiempo
al procesamiento ni afirmar más pruebas de contenido que las realmente efectuadas.

## Extrapolación exploratoria, no compromiso de full

Multiplicar los tiempos medidos de 1,000 por 381,650/1,000 da aproximadamente 10.3–17.9 h
solo para Silver bajo esas condiciones. El Parquet de2 hilos escalado por cantidad
de archivos da alrededor de111GiB. Es únicamente orden de magnitud:primer N no es
muestra poblacional, hay archivos grandes/skew, la caché cambia y no incluye todos
los costes de nuevas etapas/modelos/staging/recuperación. No es un presupuesto
verificado ni obligación de ejecutar full antes de entrega.

La entrega mantiene Silver 1,000 y Gold/modelos 100. La recuperación E2E 100 local
completó 60.058 s y auditoría 141 checks PASS,evitando depender de NTFS bloqueado. Notebook 02 offline ejecutó 8 celdas, 0 errores y 11 PNG.

La suma xxhash64 cubre ocho campos seleccionados, no todos los campos lógicos.
La auditoría verifica SHA-256 de artefactos, pero no vuelve a hashear todos los OSR
originales; usa identidades de entrada registradas. dt_sum incluye los deltas raw
del RNG y solo sirve como estadístico de consistencia, no duración del replay.
El RSS se muestreó cada 0.5 s. input_bytes son bytes únicos de fuentes exitosas,
no todos los bytes físicos leídos:la verificación también lee las fuentes.

Notebooks finales: 01 Spark PASS 5 celdas/0 errores/11 PNG y 02 offline PASS 8/0/11;
CI verificada en entorno limpio. Video de exposición a cargo del autor del proyecto.
