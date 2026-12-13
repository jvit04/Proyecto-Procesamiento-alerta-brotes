import argparse,json,os,time,math
from pathlib import Path
from confluent_kafka import Consumer,TopicPartition

def main():
 p=argparse.ArgumentParser();p.add_argument('--broker',default='localhost:29092');p.add_argument('--modo',choices=['prueba','continuo'],default='continuo');a=p.parse_args()
 dest=Path(__file__).resolve().parents[2]/'dashboard/assets/alertas_live_v3.json'
 c=Consumer({'bootstrap.servers':a.broker,'group.id':'visio-dashboard-v3','enable.auto.commit':False,'auto.offset.reset':'earliest'})
 topic='alertas-riesgo'; parts=c.list_topics(topic,timeout=10).topics[topic].partitions
 bounds={i:c.get_watermark_offsets(TopicPartition(topic,i),timeout=10) for i in parts}
 c.assign([TopicPartition(topic,i,b[0]) for i,b in bounds.items()]); pos={i:b[0] for i,b in bounds.items()}; rows={}; total=0; dirty=True; last=0
 def save():
  tmp=dest.with_suffix('.tmp');tmp.write_text(json.dumps({'schema_version':3,'generado':int(time.time()*1000),'mensajes':total,'alertas':list(rows.values())},ensure_ascii=False,allow_nan=False));os.replace(tmp,dest)
 try:
  while True:
   if a.modo=='prueba' and all(pos[i]>=b[1] for i,b in bounds.items()): break
   m=c.poll(0.5)
   if m is not None:
    if m.error(): raise RuntimeError(m.error())
    pos[m.partition()]=m.offset()+1
    try:
     r=json.loads(m.value()); e=r['enfermedad']; y=r['anio']; w=r['se']; prov=r['provincia']; k=r['alerta_id']; score=r.get('score'); nivel=r['nivel']; lote=r['lote']
     if r['schema_version']!=3 or r.get('version_modelo')!=3 or r.get('features_version')!=3 or e not in ('dengue','leptospirosis') or not isinstance(y,int) or not isinstance(w,int) or not 1<=w<=53 or k!=f'v3:{e}:{y}:{w}:{prov}' or not isinstance(lote,int) or nivel not in ('BAJO','MEDIO','ALTO','INSUFICIENTE'): continue
     if nivel!='INSUFICIENTE' and (not isinstance(score,(int,float)) or not math.isfinite(score) or not 0<=score<=1): continue
     total+=1
     if k not in rows or lote>=rows[k]['lote']: rows[k]=r;dirty=True
    except (ValueError,KeyError,TypeError): continue
   if dirty and time.monotonic()-last>=1: save();dirty=False;last=time.monotonic()
 except KeyboardInterrupt: pass
 finally:
  save();c.close();print(f'VISIO: {total} mensajes válidos, {len(rows)} alertas únicas. {dest}',flush=True)
if __name__=='__main__': main()
