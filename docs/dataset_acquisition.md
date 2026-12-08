# Dataset: procedencia y adquisición

## Fuente comprobada

Dataset: [o!rdr osu standard replay dump](https://www.kaggle.com/datasets/skihikingkevin/ordr-replay-dump),
publicado por `skihikingkevin` en Kaggle. El propietario confirmó esta URL como origen
de la copia utilizada. La API pública de Kaggle informa **CC0: Public Domain**
y última actualización `2022-11-27T07:56:08.757Z` al consultar el 8 de diciembre de 2026.
[Snapshot de metadatos y fuente](data/dataset_source.json).

La fecha corresponde a los metadatos remotos consultados; no se certificó que la
copia descargada corresponda byte a byte a una versión remota concreta. El volumen
usado es el inventario local de **31,513,865,549 bytes**. No se redistribuyen OSR,
OSU, NPY, índice original ni nombres de jugadores.

## Preparación de una copia obtenida legítimamente

1. Abrir la página de Kaggle citada, revisar la ficha y descargar el dataset con
   la opción Download; iniciar sesión si Kaggle lo solicita. La descarga no se
   ejecuta desde este repositorio ni durante el cierre.
2. Descargar y extraer una única copia en almacenamiento con capacidad suficiente;
   conservar el original inmutable. El inventario observado suma 31.51 GB lógicos.
3. Confirmar estructura relativa: `index.csv`, `replays/osr/*.osr`,
   `replays/npy/*.npy`, `beatmaps/*.osu`. No inferir columnas de NPY ni validez de
   contenido a partir de nombres de archivo.
4. Crear el entorno según el README y copiar `configs/example.toml` a
   `configs/local.toml`. Configurar `paths.input` hacia la copia y `paths.output`
   hacia otro directorio interno, con espacio para salidas y scratch.
5. Comparar estructura y esquema con Discovery antes de una reproducción futura.
   Los contratos usan `replayHash` y `beatmapHash` como strings. Las auditorías
   conservan identidades de fuente; los agregados públicos no sustituyen el corpus.

## Revisión sin descarga

El README y `notebooks/02_results_review.ipynb` permiten revisar métricas y figuras
con los agregados incluidos. Esa revisión no inicia Spark ni reconstruye datos o
modelos. La adquisición del corpus y nuevas ejecuciones no forman parte del cierre.
