#!/usr/bin/env python3
"""Wie extract_kontrolllauf.py (Anker nur aus dem Event Log), aber fuer Laeufe MIT interner Messung: Auswahl des Write-Jobs angepasst.
Anker: SQL-Ausfuehrung des Batches (Wurzel) und des Appends, Stage des Writes, Fortschrittsereignisse.
Aufruf: extract_kontrolllauf.py EVENTLOG.gz AUSGABE.csv   (Methode zeitmetriken_kontrolle_v2: Iceberg und Delta)"""
import gzip,json,collections,os,sys,pandas as pd,numpy as np,warnings; warnings.filterwarnings('ignore')
src,out=sys.argv[1],sys.argv[2]
jobs={}; jend={}; sq={}; sqe={}; prog=[]; env=None; st={}; tk=collections.defaultdict(list)
with gzip.open(src,'rt') as g:
    for l in g:
        k=l[10:90].split('"')[0]
        if k=='SparkListenerJobStart':
            e=json.loads(l); p=e.get('Properties',{}); jobs[e['Job ID']]=dict(sub=e['Submission Time'],b=p.get('streaming.sql.batchId'),grp=p.get('spark.jobGroup.id'),desc=(p.get('spark.job.description') or '')[:40].replace('\n',' '),x=p.get('spark.sql.execution.id'),stages=[(s['Stage ID'],s['Stage Name'][:34],s['Number of Tasks']) for s in e['Stage Infos']])
        elif k=='SparkListenerJobEnd':
            e=json.loads(l); jend[e['Job ID']]=(e['Completion Time'],e['Job Result']['Result'])
        elif k.endswith('SparkListenerSQLExecutionStart'):
            e=json.loads(l); sq[e['executionId']]=(e['time'],e.get('rootExecutionId'),e['description'][:40].replace('\n',' '))
        elif k.endswith('SparkListenerSQLExecutionEnd'):
            e=json.loads(l); sqe[e['executionId']]=e['time']
        elif k.endswith('QueryProgressEvent'):
            prog.append(json.loads(l)['progress'])
        elif k=='SparkListenerEnvironmentUpdate': env=json.loads(l)
        elif k=='SparkListenerStageCompleted':
            e=json.loads(l)['Stage Info']; st[e['Stage ID']]=(e.get('Submission Time'),e.get('Completion Time'),e.get('Failure Reason'))
        elif k=='SparkListenerTaskEnd':
            if '"Records Written":0' in l or '"Records Written"' not in l: continue   # nur Schreib-Tasks werden gebraucht (Beschleunigung)
            e=json.loads(l); ti=e['Task Info']; tm=e.get('Task Metrics') or {}
            tk[e['Stage ID']].append((ti['Launch Time'],ti['Finish Time'],e['Task End Reason']['Reason'],ti['Attempt'],tm.get('Executor Run Time',0),tm.get('Executor CPU Time',0)/1e6,tm.get('JVM GC Time',0),(tm.get('Output Metrics') or {}).get('Bytes Written',0),(tm.get('Output Metrics') or {}).get('Records Written',0),(tm.get('Input Metrics') or {}).get('Records Read',0),ti['Executor ID'],ti['Host']))
p=[x for x in prog if x['sources'][0]['numInputRows']>0]
print('progress events',len(prog),'with data',len(p),'batchIds',p[0]['batchId'],'-',p[-1]['batchId'],'sum rows',sum(x['sources'][0]['numInputRows'] for x in p),'rows/batch',collections.Counter(x['sources'][0]['numInputRows'] for x in p).most_common(3))
bj=collections.Counter(v['b'] for v in jobs.values()); print('jobs',len(jobs),'| jobs per batch',dict(collections.Counter(bj.values())),'| results',dict(collections.Counter(v[1] for v in jend.values())))
j0=jobs[min(jobs)]; print(' first job',j0); print(' sql exec of first job',sq[int(j0['x'])],' root',sq[sq[int(j0['x'])][1]])
sp=dict(env['Spark Properties']); print({k:sp.get(k) for k in ['spark.sql.streaming.metricsEnabled','spark.executor.memory','spark.driver.memory','spark.sql.shuffle.partitions','spark.master']})
rows=[]; P={x['batchId']:x for x in p}
BJ=collections.defaultdict(list); CH=collections.defaultdict(list)
for j,v in jobs.items():
    if v['b'] is not None and j in jend: BJ[int(v['b'])].append(j)
for x_,(t_,r_,d_) in sq.items(): CH[r_].append(x_)
for b,js in BJ.items():
    pr=P.get(b)
    if pr is None: continue
    # Write-Job: Job mit einer Stage, deren Tasks die Datensaetze des Batches schreiben (Iceberg: einziger Job; Delta: einer von 3 oder 5)
    # Mit interner Messung ist numInputRows ein Vielfaches der Batchgroesse (mehrere Lesevorgaenge): Write-Job = Stage mit den meisten geschriebenen Datensaetzen
    cand=sorted([(j,s[0]) for j in js for s in jobs[j]['stages'] if sum(t[8] for t in tk.get(s[0],[]))>=1000],key=lambda c:-sum(t[8] for t in tk.get(c[1],[])))
    if not cand: continue
    j,sid=cand[0]; v=jobs[j]; root=sq[int(v['x'])][1]
    # Append-Ausfuehrung: aeusserste SQL-Ausfuehrung unterhalb der Wurzel, die den Write-Job umschliesst
    x=min([y for y in CH[root] if y!=root and y in sqe and sq[y][0]<=v['sub'] and sqe[y]>=jend[j][0]],key=lambda y:sq[y][0])
    njobs=len(js); jpre=sum(jend[k][0]-jobs[k]['sub'] for k in js if jend[k][0]<=st[sid][0]); jpost=sum(jend[k][0]-jobs[k]['sub'] for k in js if jobs[k]['sub']>=st[sid][1]); nx=len(CH[root])
    T=tk.get(sid,[]); d=pr['durationMs']; P0=pd.Timestamp(pr['timestamp']).value//10**6; walls=[t[1]-t[0] for t in T]
    rows.append(dict(b=b,P0=P0,trig=d['triggerExecution'],addBatch=d['addBatch'],latestOffset=d.get('latestOffset',0),wal=d.get('walCommit',0),plan=d.get('queryPlanning',0),commitOff=d.get('commitOffsets',0),getBatch=d.get('getBatch',0),rows=pr['sources'][0]['numInputRows'],
        x_start=sq[x][0],x_end=sqe[x],r_start=sq[root][0],r_end=sqe[root],jsub=v['sub'],jend=jend[j][0],s_sub=st[sid][0],s_end=st[sid][1],ntask=len(T),first=min(t[0] for t in T),last=max(t[1] for t in T),maxw=max(walls),medw=float(np.median(walls)),sumw=sum(walls),run=sum(t[4] for t in T),cpu=sum(t[5] for t in T),gc=sum(t[6] for t in T),outb=sum(t[7] for t in T),outr=sum(t[8] for t in T),inr=sum(t[9] for t in T),fail=sum(1 for t in T if t[2]!='Success' or t[3]>0),nexec=len(set(t[10] for t in T)),nstages=len(v['stages']),njobs=njobs,jobs_pre=jpre,jobs_post=jpost,nsqlexec=nx))
D=pd.DataFrame(rows).sort_values('b').reset_index(drop=True)
D['append']=D.x_end-D.x_start; D['preWrite']=D.s_sub-D.x_start; D['physWrite']=D.s_end-D.s_sub; D['postWrite']=D.x_end-D.s_end; D['jobdur']=D.jend-D.jsub
D['preAppend']=D.x_start-D.r_start; D['postAppend']=D.r_end-D.x_end; D['rootdur']=D.r_end-D.r_start
D.to_csv(out,index=False)
print('batches',len(D),'ids',D.b.min(),D.b.max(),'rows sum',D.rows.sum(),'outrecs sum',D.outr.sum(),'inrecs sum',D.inr.sum(),'failed tasks',D.fail.sum(),'tasks/batch',D.ntask.value_counts().to_dict(),'execs',D.nexec.value_counts().to_dict(),'stages/job',D.nstages.value_counts().to_dict(),'jobs/batch',D.njobs.value_counts().to_dict())
d=D.iloc[1:]
print('ingestion from',pd.to_datetime(d.P0.min(),unit='ms'),'to',pd.to_datetime((d.P0+d.trig).max(),unit='ms'),'= %.2f h'%((d.P0.max()+d.trig.iloc[-1]-d.P0.min())/3.6e6))
for c in ['trig','addBatch','latestOffset','wal','plan','commitOff','rootdur','preAppend','append','preWrite','physWrite','postWrite','postAppend','jobdur','jobs_pre','jobs_post','medw','maxw']:
    print('  %-12s med %7.0f  p95 %7.0f  max %8.0f'%(c,d[c].median(),d[c].quantile(.95),d[c].max()))
print('  addBatch/trig %.4f | append/addBatch %.4f | rootdur-addBatch med %.0f | rows==outrecs %s | rows==inrecs %s'%(d.addBatch.sum()/d.trig.sum(),(d.append/d.addBatch).median(),(d.rootdur-d.addBatch).median(),(d.rows==d.outr).all(),(d.rows==d.inr).all()))
n=len(d)
for c in ['trig','physWrite','postWrite','append']: print('  %s median per decile'%c,[int(d.iloc[i*n//10:(i+1)*n//10][c].median()) for i in range(10)])
m=d.trig.median(); print('  >2x median',int((d.trig>2*m).sum()),'>1.5x',int((d.trig>1.5*m).sum()),' time share >2x %.3f'%(d[d.trig>2*m].trig.sum()/d.trig.sum()))
print('  write stage: parallelism %.2f cpu frac %.2f gap med %.0f share gap>300 %.3f'%((d.sumw/(d['last']-d['first'])).median(),(d.cpu/d.run).median(),(d.maxw-d.medw).median(),((d.maxw-d.medw)>300).mean()))
print('  throughput rec/s trigger-based %.0f'%(d.rows/d.trig*1000).median())
