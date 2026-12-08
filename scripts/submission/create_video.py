#!/usr/bin/env python3
"""Render an exactly ten-minute evidence video, using existing run JSON and PNGs.

Presentation tooling only; no dataset reads, Spark jobs, model fitting or downloads.
Spanish synthetic narration uses installed libespeak-ng through its public C API:
https://github.com/espeak-ng/espeak-ng/blob/master/src/include/espeak-ng/speak_lib.h
"""
from __future__ import annotations
import argparse
import ctypes as C
import ctypes.util
import hashlib
import json
from pathlib import Path
import re
import struct
import subprocess
import textwrap
import tomllib
import wave

REPO=Path(__file__).resolve().parents[2]
ASSETS=REPO/'submission/video-assets'
SEGMENT_SECONDS=50
SECTIONS=12


class SpanishVoice:
    """Synchronous retrieval: callback receives signed int16 mono audio."""
    def __init__(self):
        library=ctypes.util.find_library('espeak-ng')
        if not library:raise RuntimeError('libespeak-ng is required; no automatic installation')
        self.lib=C.CDLL(library)
        self.lib.espeak_Initialize.argtypes=[C.c_int,C.c_int,C.c_char_p,C.c_int]
        self.lib.espeak_Initialize.restype=C.c_int
        self.rate=self.lib.espeak_Initialize(2,0,None,0x8000)
        if self.rate<=0:raise RuntimeError('espeak initialization failed')
        self.chunks=[]
        callback=C.CFUNCTYPE(C.c_int,C.POINTER(C.c_short),C.c_int,C.c_void_p)
        @callback
        def collect(samples,count,events):
            if samples and count>0:self.chunks.append(C.string_at(samples,count*2))
            return 0
        self.callback=collect
        self.lib.espeak_SetSynthCallback.argtypes=[callback]
        self.lib.espeak_SetSynthCallback(self.callback)
        self.lib.espeak_SetVoiceByName.argtypes=[C.c_char_p]
        if self.lib.espeak_SetVoiceByName(b'es')!=0:raise RuntimeError('Spanish espeak voice unavailable')
        self.lib.espeak_SetParameter.argtypes=[C.c_int,C.c_int,C.c_int]
        self.lib.espeak_Synth.argtypes=[C.c_void_p,C.c_size_t,C.c_uint,C.c_int,C.c_uint,C.c_uint,C.POINTER(C.c_uint),C.c_void_p]
        self.lib.espeak_Synth.restype=C.c_int
        self.lib.espeak_Synchronize.restype=C.c_int
    def synthesize(self,text,wpm=155):
        self.chunks=[];self.lib.espeak_SetParameter(1,wpm,0)
        buffer=C.create_string_buffer(text.encode('utf8'));identifier=C.c_uint()
        if self.lib.espeak_Synth(buffer,len(buffer),0,1,0,1,C.byref(identifier),None)!=0:raise RuntimeError('espeak synthesis failed')
        if self.lib.espeak_Synchronize()!=0:raise RuntimeError('espeak synchronization failed')
        return b''.join(self.chunks)
    def write_segment(self,text,path,seconds=50):
        # Re-synthesize faster if numbers/punctuation extend narration beyond slot.
        for speed in (150,160,170,180,195,210):
            pcm=self.synthesize(text,speed)
            if len(pcm)/2/self.rate<=seconds-1:break
        else:raise RuntimeError('Narration exceeds its segment; shorten script')
        spoken=len(pcm)/2/self.rate
        pcm+=b'\0'*(int(seconds*self.rate)*2-len(pcm))
        with wave.open(str(path),'wb') as stream:
            stream.setnchannels(1);stream.setsampwidth(2);stream.setframerate(self.rate);stream.writeframes(pcm)
        return spoken


def load_sources(run_path,config_path,benchmarks_path=None,validation_path=None):
    run=json.loads(run_path.read_text());cfg=tomllib.loads(config_path.read_text())
    if not run.get('evaluation') or not run.get('visualization'):raise ValueError('Video requires a completed E2E run with evaluation and plots')
    test={r['model']:r for r in run['evaluation']['metrics']['rows'] if r['split']=='test'}
    if set(test)!={'persistence','constant_velocity','linear_regression'}:raise ValueError('Missing test metrics')
    if len({(r['examples'],r['replays']) for r in test.values()})!=1:raise ValueError('Models must share test observation scope')
    for key in ('horizon_ms','history_ms','max_gap_ms','label_gap_ms','max_examples_per_replay'):
        if cfg['ml'][key]!=run['gold']['config'][key]:raise ValueError('Config does not match evaluated experiment: '+key)
    validation=([json.loads(p.read_text()) for p in (validation_path if isinstance(validation_path,list) else [validation_path])] if validation_path else None)
    benchmark=json.loads(benchmarks_path.read_text()) if benchmarks_path else None
    return run,cfg,test,benchmark,validation


def build_sections(run,cfg,test,benchmark,validation):
    telemetry=run.get('_silver_extension',run)['silver']['metrics']
    n=telemetry['files_selected'];events=telemetry['frames_effective'];model_n=run['silver']['metrics']['files_selected']
    examples=run['gold']['metrics']['examples'];splits=run['gold']['metrics']['split_counts'];h=run['gold']['config']['horizon_ms']
    perf=lambda model:f"{test[model]['euclidean_mean']:.2f}".replace('.',',')
    test_n=test['linear_regression']['examples'];test_replays=test['linear_regression']['replays']
    validation_checks=sum(len(v.get('checks',[])) for v in (validation or []))
    validate_text=(f'Los informes independientes adjuntos registran {validation_checks} comprobaciones listadas y su alcance. Las pruebas de integración se describen por separado.' if validation else 'La validación automatizada y los informes independientes se incluyen por separado; este video no inventa un conteo actualizado de pruebas.')
    bench_text=(f'La matriz adjunta contiene {len(benchmark["runs"])} mediciones, una por combinación. Las fuentes parten de commits nuevos, con caché del sistema operativo caliente; no se estima varianza con una sola repetición.' if benchmark else 'La matriz de benchmarks se entrega por separado cuando termina; aquí no se atribuyen tiempos ni mejoras a experimentos que no están en el manifiesto utilizado.')
    return [
('Propósito y alcance','Pipeline funcional de Big Data · v0.1',
'''osu Coach transforma replays de osu en datos verificables para analizar el movimiento del cursor. Esta versión entrega un motor de datos y una demostración predictiva completa. El recorrido incluye ingesta con Spark, decodificación, almacenamiento Parquet, características causales, entrenamiento, evaluación y visualización. El objetivo académico es demostrar ese recorrido con evidencia reproducible. No se implementan interfaces web, cuentas de usuario ni recomendaciones personalizadas. Las redes neuronales y los perfiles longitudinales quedan fuera de esta versión. Esta exposición utiliza narración sintética en español y resultados guardados de una ejecución real. Las siguientes secciones muestran qué se procesó, cómo se verificó y cuáles son sus límites.''',None),
('Dataset y cobertura','381,570 filas de índice · 381,650 archivos OSR',
'''El inventario completo encontró trescientos ochenta y un mil quinientas setenta filas en el índice, y trescientos ochenta y un mil seiscientos cincuenta archivos de replay. También hay beatmaps y archivos NumPy previamente existentes. Su presencia no demuestra que sean correctos ni permite asumir el significado de sus columnas. El índice completo se incorporó a Bronze, pero la decodificación y el experimento predictivo usan un subconjunto acotado. Por tanto, ingesta completa del índice no significa procesamiento completo del corpus. Se detectaron fuentes no indexadas y mapas vacíos. Los originales se conservan intactos, y cada selección queda registrada para repetir el experimento.''','corpus_coverage.png'),
('Infraestructura reproducible','Spark local · almacenamiento externo · reservas',
'''El procesamiento utiliza PySpark en modo local, sobre un solo equipo. No se afirma que exista un clúster físico distribuido. Las versiones de Python, Java y Spark se fijaron y se comprobaron mediante consultas SQL, lectura y escritura Parquet y una prueba de regresión de MLlib. Un disco externo NTFS proporciona aproximadamente uno coma cincuenta y dos terabytes disponibles en la medición inicial. Las salidas de producción van al disco externo; el dataset original permanece local. Se encontraron bloqueos en temporales NTFS, por lo que se permite scratch interno configurable. Las rutas, el paralelismo y las reservas de espacio se controlan de forma centralizada. Se evita ejecutar trabajos intensivos simultáneos.''',None),
('Bronze, Silver y Gold','Manifiestos → eventos → ejemplos causales',
'''La arquitectura separa tres capas. Bronze conserva la ingesta del índice y los manifiestos técnicos, excluyendo nombre de jugador, resumen y dirección remota de la publicación. Silver contiene metadatos y eventos decodificados con esquemas explícitos y versionados. Gold construye ejemplos experimentales de movimiento a partir de Silver. El decodificador es Python independiente del motor Spark, lo que permite probarlo con una referencia distinta. Spark distribuye el trabajo entre sus procesos locales y agrupa resultados en archivos Parquet por lotes. Los manifiestos conectan las tres capas sin duplicar los replays originales. Esta separación permite cambiar un experimento sin alterar la fuente canónica.''','volume.png'),
('Decodificación y relojes','Eventos especiales y anomalías preservados',
'''Los replays contienen deltas temporales irregulares, coordenadas y máscaras de pulsación. El decodificador conserva el ordinal raw, los marcadores iniciales y el evento final de semilla. Los marcadores iniciales avanzan el reloj raw; la semilla no representa una pulsación. Sumar únicamente los eventos devueltos por una librería podía perder un desplazamiento temporal importante. Por eso se guardan ambos relojes y su diferencia. También permanecen los deltas cero o negativos y las coordenadas fuera del campo, acompañados de indicadores de calidad. No se recortan posiciones ni se reordenan eventos silenciosamente. La gráfica muestra una distribución medida de intervalos, incluyendo la necesidad de identificar excepciones.''','raw_intervals.png'),
('Integridad e incrementalidad','Hashes separados · commits verificados',
'''La identidad de una fuente usa SHA doscientos cincuenta y seis del contenido. Se mantienen separados el MD cinco del archivo, los hashes del índice y de la cabecera, y los modificadores de ambas fuentes. Una discrepancia no se corrige sin evidencia. Cada lote se escribe primero en staging, se verifica al volver a leer y se publica mediante un manifiesto con checksums y renombrado. Las unidades confirmadas pueden reutilizarse aunque cambie la selección. Una interrupción previa a publicar no convierte los archivos parciales en resultados válidos. Los archivos incompatibles se registran como errores y no impiden procesar las demás fuentes. Los contadores distinguen intentos, éxitos y reutilización.''','quality.png'),
('Ejecución observada',f'{n:,} replays · {events:,} eventos raw',
f'''La ejecución de telemetría seleccionó {n} replays y produjo {events} eventos raw efectivos. El experimento Gold y los modelos usan {model_n} replays, no necesariamente toda esa telemetría. Estos conteos proceden del manifiesto de la ejecución, no de una estimación del corpus completo. Los bytes originales verificados se distinguen de los bytes decodificados nuevos. El tamaño físico de Parquet puede incluir otros replays cuando se reutilizan lotes compartidos, por lo que el lector aplica el alcance exacto de la selección. La trayectoria mostrada proviene de resultados reales de Spark y no de un ejemplo dibujado a mano. Su forma describe movimiento observado; por sí sola no diagnostica habilidad ni explica la intención del jugador.''','trajectory.png'),
('Gold causal y separación',f'Horizonte {h} ms · {examples:,} ejemplos',
f'''El experimento predice posición del cursor a un horizonte de {h} milisegundos. Las características utilizan únicamente el presente y el pasado: desplazamientos recientes, velocidades, intervalos y estado de pulsaciones. Las etiquetas futuras pueden interpolarse solo dentro del segmento válido y bajo límites temporales explícitos. Las ventanas no atraviesan discontinuidades ni intervalos no positivos. La asignación entre entrenamiento, validación y prueba se persiste por replay antes de construir ventanas. En esta ejecución hay {examples} ejemplos, con un límite de mil por replay. La separación impide compartir frames del mismo replay entre particiones, aunque no garantiza generalización a jugadores o mapas totalmente desconocidos.''','speed.png'),
('Modelos y comparación','Persistencia · velocidad constante · regresión lineal',
'''Se implementan dos referencias sencillas. Persistencia mantiene la posición actual; velocidad constante extrapola el último movimiento observado. El modelo aprendido utiliza dos regresiones lineales de Spark MLlib, una para la componente horizontal y otra para la vertical. El ajuste se realiza exclusivamente con entrenamiento. Las tres alternativas se comparan sobre exactamente las mismas observaciones evaluables, de modo que la cobertura no favorezca artificialmente a una. Se reportan errores por eje, error euclidiano, raíz del error cuadrático espacial, percentil noventa y cinco y agregados por replay. Un resultado mejor en esta muestra no prueba que la regresión sea superior en cualquier jugador, modificador o patrón.''','models.png'),
('Resultados reales de prueba',f'Euclidiano medio: LR {perf("linear_regression")} · VC {perf("constant_velocity")} · P {perf("persistence")}',
f'''En prueba se evaluaron {test_n} observaciones de {test_replays} replays. El error euclidiano medio fue {perf('linear_regression')} unidades para regresión lineal, {perf('constant_velocity')} para velocidad constante y {perf('persistence')} para persistencia. En este subconjunto la regresión mejora ambas referencias bajo el protocolo fijado. Las unidades son coordenadas del campo de juego, no puntos de puntuación ni porcentaje de habilidad. Las métricas macro por replay complementan las métricas micro por observación. La distribución de errores y su cola también importan: un promedio favorable no elimina errores grandes. Estos números describen esta selección y horizonte; no autorizan recomendaciones personalizadas ni conclusiones causales sobre el rendimiento humano.''','models.png'),
('Validación y escalamiento','Medir antes de ampliar el corpus',
f'''{validate_text} Se contrastó el lector de replays con una implementación independiente y se probaron casos corruptos, truncados, relojes especiales, recuperación e incrementalidad. {bench_text} El tiempo total observado puede incluir reutilización, entrenamiento y gráficos; no debe confundirse con el rendimiento de decodificar fuentes nuevas. Escalar requiere medir bytes, frames, archivos Parquet, memoria, tiempo y cobertura acumulada. Un subconjunto mayor de Silver no obliga a construir Gold o entrenar sobre todos sus frames. La prioridad es completar y validar el recorrido antes de optimizar.''','silver_volume.png'),
('Entrega y límites','Código + informe + notebook + evidencia',
'''La entrega incluye código reproducible, configuración, documentación de contratos y decisiones, pruebas, resultados, visualizaciones y este video. El repositorio permite entender y repetir el procedimiento con acceso autorizado al dataset; no redistribuye los replays originales. La demostración cumple ingesta, procesamiento, almacenamiento, modelo y visualización sobre datos reales. El corpus completo no se presenta como decodificado y los resultados no se extrapolan sin mediciones. Quedan como trabajo futuro la asociación más profunda con mapas, la segmentación de patrones y los perfiles longitudinales. Para esta versión, el resultado central es una base trazable, incremental y comprobable que transforma archivos raw en un experimento predictivo evaluado.''',None)
    ]


def draw_slide(number,title,subtitle,narration,plot,target):
    from PIL import Image,ImageDraw,ImageFont
    im=Image.new('RGB',(1280,720),'#0b1424');draw=ImageDraw.Draw(im)
    font_path='/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf'
    font=lambda size:ImageFont.truetype(font_path,size)
    draw.rectangle((0,0,1280,10),fill='#50d6b0')
    draw.text((52,34),'osu! Coach  /  Data Engine v0.1',font=font(21),fill='#8fa8c7')
    for i,line in enumerate(textwrap.wrap(title,43)):draw.text((52,84+52*i),line,font=font(40),fill='white')
    draw.text((52,165),subtitle,font=font(22),fill='#50d6b0')
    if plot:
        graphic=Image.open(plot).convert('RGB');graphic.thumbnail((1160,430))
        im.paste(graphic,((1280-graphic.width)//2,214+(430-graphic.height)//2))
    else:
        bullets={1:['Ingesta real con Apache Spark','Parquet + análisis + predicción','Alcance acotado y resultados verificables'],3:['Python 3.12 · Spark 3.5.7 · Java 11','Modo local: un solo equipo','Disco externo y reservas configuradas'],12:['Código, informe técnico y notebook','Pruebas e integridad independientes','Cobertura y límites documentados']}.get(number,['Datos originales → evidencia reproducible'])
        for j,line in enumerate(bullets):draw.text((76,262+j*92),'• '+line,font=font(32),fill='#e5edf9')
    draw.text((52,674),'Resultados de ejecución real · Narración sintética en español',font=font(16),fill='#8fa8c7')
    draw.text((1150,674),f'{number:02d} / 12',font=font(16),fill='#8fa8c7');im.save(target)


def mp4_duration(path):
    """Read movie duration directly from MP4 mvhd; do not trust rounded console text."""
    with path.open('rb') as f:
        end=path.stat().st_size
        while f.tell()<end:
            start=f.tell();head=f.read(8)
            if len(head)<8:break
            size,kind=struct.unpack('>I4s',head);header=8
            if size==1:size=struct.unpack('>Q',f.read(8))[0];header=16
            if size==0:size=end-start
            if kind==b'moov':
                moov_end=start+size
                while f.tell()<moov_end:
                    child_start=f.tell();child=f.read(8)
                    if len(child)<8:break
                    child_size,child_kind=struct.unpack('>I4s',child)
                    if child_kind==b'mvhd':
                        data=f.read(min(child_size-8,40));version=data[0]
                        if version==0:scale,duration=struct.unpack_from('>II',data,12)
                        elif version==1:scale=struct.unpack_from('>I',data,20)[0];duration=struct.unpack_from('>Q',data,24)[0]
                        else:raise ValueError('unsupported mvhd version')
                        return duration/scale
                    if child_size<8:raise ValueError('invalid MP4 child box')
                    f.seek(child_start+child_size)
            if size<header:raise ValueError('invalid MP4 box')
            f.seek(start+size)
    raise ValueError('MP4 mvhd missing')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run',type=Path);parser.add_argument('--config',type=Path);parser.add_argument('--output',type=Path)
    parser.add_argument('--benchmarks',type=Path);parser.add_argument('--validation',type=Path,action='append');parser.add_argument('--silver-run',type=Path)
    parser.add_argument('--prepare-only',action='store_true');parser.add_argument('--voice-test',action='store_true')
    args=parser.parse_args();ASSETS.mkdir(parents=True,exist_ok=True)
    if args.voice_test:
        voice=SpanishVoice();pcm=voice.synthesize('Prueba de narración sintética en español.',150)[:voice.rate*5*2]
        path=ASSETS/'voice-test.wav'
        with wave.open(str(path),'wb') as out:out.setnchannels(1);out.setsampwidth(2);out.setframerate(voice.rate);out.writeframes(pcm)
        print(json.dumps({'voice_test_seconds':len(pcm)/2/voice.rate,'sample_rate':voice.rate,'path':str(path)}));return
    if not all((args.run,args.config,args.output)):parser.error('--run, --config and --output required')
    if args.output.exists():parser.error('refusing to overwrite an existing video')
    run,cfg,test,benchmark,validation=load_sources(args.run,args.config,args.benchmarks,args.validation)
    if args.output.resolve().is_relative_to(Path(cfg['paths']['input']).resolve()):parser.error('output must be outside immutable dataset')
    if args.silver_run:run['_silver_extension']=json.loads(args.silver_run.read_text())
    if validation and any(v.get('status')!='PASS' for v in validation):raise ValueError('Refusing to describe failing validation as passed')
    sections=build_sections(run,cfg,test,benchmark,validation)
    benchmark_plot=None
    if benchmark:
        import matplotlib
        matplotlib.use('Agg')
        import matplotlib.pyplot as plt
        rows=benchmark['runs'];sizes=sorted({r['size'] for r in rows});threads=sorted({r['threads'] for r in rows})
        fig,ax=plt.subplots(figsize=(11.6,4.3),dpi=100)
        width=.8/max(1,len(threads))
        for j,thread in enumerate(threads):
            values=[next(r['elapsed_seconds'] for r in rows if r['size']==size and r['threads']==thread) for size in sizes]
            ax.bar([i+(j-(len(threads)-1)/2)*width for i in range(len(sizes))],values,width,label=f'local[{thread}]')
        ax.set_xticks(range(len(sizes)),[str(size) for size in sizes]);ax.set_xlabel('Replays');ax.set_ylabel('Tiempo observado (s)');ax.legend();ax.set_title('Silver: mediciones reales · 1 repetición · OS warm, commits nuevos')
        fig.tight_layout();benchmark_plot=ASSETS/'benchmark-measured.png';fig.savefig(benchmark_plot);plt.close(fig)
    if len(sections)!=12:raise ValueError('exactly 12 sections required')
    plots=Path(run['visualization'].get('output_path',Path(run['visualization'].get('report_path','')).parent))
    voice=SpanishVoice();items=[]
    for i,(title,subtitle,narration,plot_name) in enumerate(sections,1):
        image=ASSETS/f'{i:02d}.png';audio=ASSETS/f'{i:02d}.wav'
        plot=benchmark_plot if i==11 and benchmark_plot else (plots/plot_name if plot_name else None)
        if plot is not None and not plot.is_file():raise FileNotFoundError(f'Required real plot missing: {plot.name}')
        draw_slide(i,title,subtitle,narration,plot,image)
        duration=voice.write_segment(narration,audio)
        items.append(dict(section=i,start_seconds=(i-1)*50,end_seconds=i*50,title=title,subtitle=subtitle,narration=narration,words=len(narration.split()),spoken_seconds=duration,plot=plot_name))
    evidence={'source_run_sha256':hashlib.sha256(args.run.read_bytes()).hexdigest(),'source_run_file':args.run.name,'duration_seconds':600,'voice':'libespeak-ng Spanish, synthetic','sections':items,'benchmark_attached':bool(benchmark),'validation_attached':bool(validation),'silver_source_file':args.silver_run.name if args.silver_run else None,'validation_checks_listed':sum(len(v.get('checks',[])) for v in (validation or []))}
    (ASSETS/'video_manifest.json').write_text(json.dumps(evidence,indent=2,ensure_ascii=False)+'\n')
    if args.prepare_only:print(json.dumps({'prepared':12,'words':sum(i['words'] for i in items)}));return
    import imageio_ffmpeg
    ffmpeg=imageio_ffmpeg.get_ffmpeg_exe();segments=[]
    for i in range(1,13):
        target=ASSETS/f'{i:02d}.mp4';segments.append(target)
        command=[ffmpeg,'-y','-hide_banner','-loglevel','error','-loop','1','-framerate','1','-i',str(ASSETS/f'{i:02d}.png'),'-i',str(ASSETS/f'{i:02d}.wav'),'-t','50','-r','12','-c:v','libx264','-preset','ultrafast','-tune','stillimage','-crf','26','-threads','1','-pix_fmt','yuv420p','-c:a','aac','-b:a','96k',str(target)]
        subprocess.run(command,check=True)
    listing=ASSETS/'concat.txt';listing.write_text('\n'.join("file '"+str(p).replace("'","'\\''")+"'" for p in segments)+'\n')
    args.output.parent.mkdir(parents=True,exist_ok=True)
    subprocess.run([ffmpeg,'-y','-hide_banner','-loglevel','error','-f','concat','-safe','0','-i',str(listing),'-t','600','-c','copy','-movflags','+faststart',str(args.output)],check=True)
    probe=subprocess.run([ffmpeg,'-hide_banner','-i',str(args.output)],capture_output=True,text=True)
    match=re.search(r'Duration:\s*(\d+):(\d+):([\d.]+)',probe.stderr)
    duration=mp4_duration(args.output)
    if not match or abs(duration-600)>0.05:raise SystemExit(f'FAIL: video duration {duration}, expected 600 ± 0.05')
    evidence.update(actual_duration_seconds=duration,output_bytes=args.output.stat().st_size,output_sha256=hashlib.sha256(args.output.read_bytes()).hexdigest())
    (ASSETS/'video_manifest.json').write_text(json.dumps(evidence,indent=2,ensure_ascii=False)+'\n')
    print(json.dumps({'output':str(args.output),'duration_seconds':duration,'bytes':args.output.stat().st_size,'words':sum(i['words'] for i in items)}))

if __name__=='__main__':main()
