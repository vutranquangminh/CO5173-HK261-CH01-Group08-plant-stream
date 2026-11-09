"""All-BR Python live demo, SSE observer, Cassandra history and read-only Kafka/CQL tools."""
import argparse, copy, json, os, subprocess, sys, threading, time, uuid
from collections import deque
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlencode, urlparse, parse_qs
from urllib.request import Request, urlopen
from runtime import Demo, HERE, ROOT, STATE, CURRENT, HIDDEN, TZ, get, post
from all_simulator import AllPlant

SECTIONS=('production','maintenance','quality','supply')
STREAMS='raw_to_parquet,br1_oee,br2_stop_alerts,br3_machine_health,br5_defects,br6_batch_trace,material_shortage,material_forecast'
BATCHES='br1_oee,br2_stop_alerts,br3_machine_health,br5_defects,br6_batch_trace,material_shortage,material_forecast,br4_repair_plan'


class AllDemo(Demo):
    def __init__(self,config):
        super().__init__(config)
        self.plant=AllPlant(self.directory,config['run_id'])
        self.compose=['docker','compose','-p',config['project'],'-f',str(self.source/'docker-compose.dev.yml'),
            '-f',str(self.source/'docker-compose.app.yml'),'-f',str(HERE/'app.override.yml'),'--profile','app']
        self.env=dict(os.environ,BACKEND_PORT=os.environ.get('BACKEND_PORT','18081'))
        self.live={'A':{},'B':{}}
        self.sse_status={}
        self.active_jobs={}
        self.job_index=0
        self.b_initialized=False
        self.selected_batch_b='BATCH-001'
        self.log_lock=threading.Lock()
        self.b_state['interval_seconds']=90
        self.mounted='/opt/app/data/live/'+config['run_id']
        self.seed_dir=self.source/'data/live'/config['run_id']
        self.seed_dir.mkdir(parents=True,exist_ok=True)
        maint='machine_id,maint_ts,component,note\n'+''.join('L1-'+m+','+(datetime.now(TZ)-timedelta(days=60)).isoformat()+',demo,synthetic training history\n' for m in ('MIXER','FILLER','CAPPER','LABELER'))
        (self.seed_dir/'maintenance.csv').write_text(maint,encoding='utf-8')

    def job(self,keyspace,job,continuous,group=None):
        self.job_index+=1
        label=('a' if keyspace=='plant' else 'b')+('-streams' if continuous else '-batch')
        name='ps-all-'+self.config['run_id']+'-'+label+'-'+str(self.job_index)
        log=self.directory/(label+'.log')
        args=[*self.compose,'run','--no-deps','--name',name,'--label','plant-stream.demo=python-live',
            '--label','plant-stream.demo.run='+self.config['run_id'],'-e','KEYSPACE='+keyspace,
            '-e','RUN_MODE='+('stream' if continuous else 'batch'),'-e','SPARK_MASTER=local[4]',
            '-e','DRIVER_MEMORY='+('2g' if continuous else '1g'),'-e','SHUFFLE_PARTITIONS=2',
            '-e','CHECKPOINT_ROOT='+self.mounted+'/checkpoints','-e','PARQUET_ROOT='+self.mounted+'/raw',
            '-e','MAINT_PATH='+self.mounted+'/maintenance.csv','-e','GROUP_JOBS='+(group or ''),
            '-e','STARTING_OFFSETS='+json.dumps(self.plant.offsets,separators=(',',':'))]
        if continuous:args+=['-d','--publish','127.0.0.1:4041:4040']
        else:args+=['--rm']
        args+=['spark',job]
        with self.lock:self.active_jobs[label]={'container':name,'job':job,'group':group,'started_at':datetime.now(TZ).isoformat(),'status':'starting'}
        if continuous:
            self.command(args,check=True,capture_output=True,text=True)
            output=log.open('a',encoding='utf-8')
            follower=subprocess.Popen(['docker','logs','--follow',name],stdout=output,stderr=subprocess.STDOUT,creationflags=HIDDEN)
            self.followers.append((follower,output))
        else:
            with log.open('a',encoding='utf-8') as output:self.command(args,check=True,stdout=output,stderr=subprocess.STDOUT,timeout=900)
            with self.lock:self.active_jobs[label]['status']='completed'

    def boot(self):
        try:
            self.phase='Kết nối Python với cả 5 topic và gieo lịch sử synthetic'
            threading.Thread(target=self.collect,daemon=True).start()
            self.plant.connect_and_seed()
            (self.directory/'starting-offsets.json').write_text(json.dumps(self.plant.offsets,indent=2))
            self.phase='Khởi tạo Bronze Parquet, baseline BR3 và kế hoạch BR4 cho A'
            self.job('plant','group',False,'raw_to_parquet,br3_baseline,br4_maintenance_log,br3_machine_health,br4_repair_plan')
            self.phase='Khởi tạo baseline B từ cùng raw seed với A'
            self.job('plant_b','group',False,'br3_baseline,br4_maintenance_log')
            self.b_initialized=True
            self.phase='Đang khởi chạy streaming BR1/2/3/5/6/7/8 cho A'
            self.job('plant','group',True,STREAMS)
            deadline=time.monotonic()+300
            while not self.stop.wait(2) and time.monotonic()<deadline:
                if self.all_ready('A'):break
            else:raise RuntimeError('A did not produce fresh results for every BR; inspect a-streams.log')
            self.ready=True
            self.phase='A đã có đủ BR1–BR8; Python live, đang chạy batch B đầu tiên'
            self.plant.control('auto')
            threading.Thread(target=self.schedule_all,daemon=True).start()
        except Exception as error:
            self.fatal=str(error);self.phase='Lỗi khởi động: '+str(error)
            import traceback;traceback.print_exc()

    def all_ready(self,solution):
        with self.lock:
            pages=self.live[solution]
            checks={'production':'oee','maintenance':'health','quality':'defects','supply':'inventory'}
            for section,key in checks.items():
                rows=pages.get(section,{}).get('data',{}).get('snapshot',{}).get(key,[])
                if not any(r.get('writeTs','')>=self.config['started_utc'] for r in rows):return False
            return bool(pages['maintenance']['data']['snapshot']['repair']['items']) and bool(pages['quality']['data']['snapshot'].get('trace')) and len(pages['supply']['data']['snapshot']['forecast'])==3

    def run_b(self):
        with self.lock:self.b_state.update(busy=True,started_at=datetime.now(TZ).isoformat(),error=None)
        try:
            self.job('plant_b','group',False,('br3_baseline,br4_maintenance_log,' if not self.b_initialized else '')+BATCHES)
            self.b_initialized=True
            self.job('plant','br4_repair_plan',False)
            with self.lock:
                self.b_state['finished_at']=datetime.now(TZ).isoformat()
                self.phase='Đang chạy đủ BR1–BR8 · A streaming · B availableNow + BR4 theo lịch demo'
        except Exception as error:
            with self.lock:self.b_state['error']=str(error)
        finally:
            with self.lock:self.b_state.update(busy=False,next_at=(datetime.now(TZ)+timedelta(seconds=90)).isoformat())

    def schedule_all(self):
        self.run_b()
        self.schedule_b()

    def consume_sse(self,solution,section):
        while not self.stop.is_set():
            selected_batch=(self.selected_batch_b if solution=='B' else self.plant.last_completed_batch) or 'BATCH-001'
            query=urlencode({'solution':solution,'section':section,'day':datetime.now(TZ).date(),
                'line':'L1','machine':'L1-CAPPER','material':'CAP','batch':selected_batch})
            key=solution+'-'+section
            try:
                with urlopen(Request('http://127.0.0.1:8088/api/v1/dashboard/events?'+query,headers={'Accept':'text/event-stream'}),timeout=25) as response:
                    event=''
                    for raw in response:
                        if self.stop.is_set():return
                        line=raw.decode().rstrip('\r\n')
                        if line.startswith('event:'):event=line[6:].strip()
                        elif line.startswith('data:'):
                            value=json.loads(line[5:])
                            with self.lock:
                                self.sse_status[key]={'event':event,'at':datetime.now(TZ).isoformat()}
                                if event=='dashboard':
                                    self.live[solution][section]=value
                                    if section=='supply':
                                        payload=value['data'];snap=payload['snapshot']
                                        self.api[solution]={'checked_at':datetime.now(TZ).isoformat(),
                                            'inventory':{**value,'data':{'items':snap['inventory']}},
                                            'forecast':{**value,'data':{'items':snap['forecast']}},
                                            'alerts':{**value,'data':payload['alerts']}}
                            if event=='dashboard':
                                with self.log_lock,(self.directory/'spring-events.jsonl').open('a',encoding='utf-8') as log:
                                    log.write(json.dumps({'solution':solution,'section':section,'received_at':datetime.now(TZ).isoformat(),'payload':value},ensure_ascii=False)+'\n')
                        # Reconnect a quality subscription when the selected completed batch changes.
                        next_batch=(self.selected_batch_b if solution=='B' else self.plant.last_completed_batch) or 'BATCH-001'
                        if section=='quality' and next_batch!=selected_batch:break
            except Exception as error:
                with self.lock:self.sse_status[key]={'error':str(error),'at':datetime.now(TZ).isoformat()}
            self.stop.wait(3)

    def collect(self):
        for solution in ('A','B'):
            for section in SECTIONS:threading.Thread(target=self.consume_sse,args=(solution,section),daemon=True).start()
        while not self.stop.is_set():
            try:
                self.collect_spark()
                self.collect_db(datetime.now(TZ).date())
            except Exception as error:
                with self.lock:self.spark['collector_error']=str(error)
            self.stop.wait(10)

    def collect_spark(self):
        result=self.command(['docker','ps','-a','--filter','label=plant-stream.demo.run='+self.config['run_id'],'--format','{{json .}}'],capture_output=True,text=True,timeout=10)
        containers=[json.loads(line) for line in result.stdout.splitlines()]
        logs={}
        for label in ('a-streams','a-batch','b-batch'):
            path=self.directory/(label+'.log')
            lines=path.read_text(encoding='utf-8',errors='replace').splitlines() if path.exists() else []
            markers=[json.loads(line.split('SUPPLY_BATCH_WRITTEN ',1)[1]) for line in lines if 'SUPPLY_BATCH_WRITTEN ' in line]
            logs[label]={'last_supply_batches':markers[-4:],'tail':lines[-8:]}
        with self.lock:self.spark={'containers':containers,'logs':logs,'jobs':dict(self.active_jobs)}

    def collect_db(self,day):
        super().collect_db(day)
        # For B, select a completed batch actually present in its sink, rather than the newer A batch.
        # This is a bounded local-demo preview, not a production latest-by-line index.
        sql='SELECT JSON batch_id,line,end_ts FROM plant_b.batch_trace LIMIT 100;'
        result=self.command([*self.compose,'exec','-T','cassandra','cqlsh','--request-timeout=10','-e',sql],capture_output=True,text=True,check=True,timeout=20)
        rows=[json.loads(line.strip()) for line in result.stdout.splitlines() if line.strip().startswith('{')]
        matches=[r for r in rows if r.get('line')=='L1' and r.get('end_ts')]
        if matches:self.selected_batch_b=max(matches,key=lambda r:r['end_ts'])['batch_id']

    def snapshot(self):
        state=super().snapshot()
        with self.lock:state.update(scope='BR1–BR8',live=copy.deepcopy(self.live),sse_status=copy.deepcopy(self.sse_status),history_store='Cassandra dashboard_history',started_utc=self.config['started_utc'])
        return state

    def cql_peek(self,solution,table):
        if solution not in ('A','B'):raise ValueError('Unknown solution')
        allowed=('oee_by_line','alerts','machine_health','machine_baseline','repair_plan','defect_rate','defective_bottles','batch_trace','inventory_now','material_forecast','dashboard_history')
        if table not in allowed:raise ValueError('Unknown table')
        ks='plant' if solution=='A' else 'plant_b'
        sql='SELECT JSON * FROM '+ks+'.'+table+' LIMIT 30;'
        r=self.command([*self.compose,'exec','-T','cassandra','cqlsh','--request-timeout=10','-e',sql],check=True,capture_output=True,text=True,timeout=20)
        def decode(line):
            try:return json.loads(line)
            except json.JSONDecodeError:
                # cqlsh's table renderer doubles backslashes, including escapes inside SELECT JSON text.
                return json.loads(line.replace('\\\\','\\'))
        return {'query':sql,'rows':[decode(line.strip()) for line in r.stdout.splitlines() if line.strip().startswith('{')],
            'note':'Read-only bounded preview, not a full-table count','at':datetime.now(TZ).isoformat()}


def serve(config):
    demo=AllDemo(config)
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def reply(self,value,code=200):
            raw=json.dumps(value,ensure_ascii=False).encode();self.send_response(code)
            self.send_header('Content-Type','application/json; charset=utf-8');self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw)
        def do_GET(self):
            path=urlparse(self.path);query=parse_qs(path.query)
            try:
                if path.path in ('/api/state','/api/health'):return self.reply(demo.snapshot())
                if path.path=='/events':
                    self.send_response(200);self.send_header('Content-Type','text/event-stream');self.send_header('Cache-Control','no-cache');self.end_headers()
                    try:
                        while not demo.stop.is_set():
                            self.wfile.write(('data: '+json.dumps(demo.snapshot(),ensure_ascii=False)+'\n\n').encode());self.wfile.flush();demo.stop.wait(2)
                    except (BrokenPipeError,ConnectionResetError,ConnectionAbortedError):pass
                    return
                if path.path=='/api/history':
                    allowed={'solution','section','day','line','machine','material','batch','limit'}
                    if set(query)-allowed:raise ValueError('Unknown history filter')
                    return self.reply(get('http://127.0.0.1:8088/api/v1/dashboard/history?'+urlencode(query,doseq=True),20))
                if path.path=='/api/cassandra':return self.reply(demo.cql_peek(query.get('solution',['A'])[0],query.get('table',['inventory_now'])[0]))
                if path.path=='/api/runs':
                    return self.reply([json.loads(p.read_text(encoding='utf-8')) for p in sorted((STATE/'runs').glob('*/config.json'),reverse=True)])
                if path.path=='/api/log':
                    run=query.get('run',[config['run_id']])[0];stage=query.get('stage',['python'])[0]
                    names={'python':'python-events.jsonl','kafka':'kafka-observed.jsonl','spring':'spring-events.jsonl'}
                    if stage not in names or not run or any(c not in '0123456789-abcdef' for c in run):raise ValueError('Invalid log selection')
                    limit=min(1000,max(1,int(query.get('limit',['100'])[0])))
                    log=STATE/'runs'/run/names[stage]
                    if not log.exists():return self.reply({'items':[],'file':str(log)})
                    with log.open(encoding='utf-8') as source:lines=deque(source,maxlen=limit)
                    return self.reply({'items':[json.loads(line) for line in lines],'file':str(log)})
                if path.path in ('/walkthrough.js','/useful_views.js'):
                    raw=(HERE/path.path.lstrip('/')).read_bytes();self.send_response(200);self.send_header('Content-Type','application/javascript; charset=utf-8');self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw);return
                if path.path in ('/','/index.html','/simulator','/kafka','/cassandra','/history','/dashboard'):
                    raw=(HERE/'all-index.html').read_bytes();self.send_response(200);self.send_header('Content-Type','text/html; charset=utf-8');self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw);return
                self.reply({'error':'not found'},404)
            except Exception as error:self.reply({'error':str(error)},400)
        def do_POST(self):
            origin=self.headers.get('Origin')
            if origin and urlparse(origin).netloc not in ('127.0.0.1:4310','localhost:4310'):return self.reply({'error':'wrong origin'},403)
            try:
                length=int(self.headers.get('Content-Length','0'))
                if not 0<=length<=2048:raise ValueError('Invalid payload size')
                action=json.loads(self.rfile.read(length) or b'{}').get('action')
                if self.path=='/api/shutdown':
                    self.reply({'stopping':True})
                    def finish():demo.shutdown();server.shutdown()
                    threading.Thread(target=finish,daemon=True).start();return
                if self.path!='/api/control':return self.reply({'error':'not found'},404)
                if action=='sync-b':demo.b_requested.set()
                elif not demo.ready:raise ValueError('Đang khởi tạo pipeline; các nút sẽ mở khi A sẵn sàng')
                else:demo.plant.control(action)
                self.reply({'accepted':action})
            except Exception as error:self.reply({'error':str(error)},400)
    server=ThreadingHTTPServer(('127.0.0.1',config['port']),Handler)
    threading.Thread(target=demo.boot,daemon=True).start();server.serve_forever()


def start():
    try:
        old=get('http://127.0.0.1:4310/api/state')
        if old.get('scope')=='BR1–BR8':
            if Path(old.get('source','')).resolve()!=ROOT:
                raise RuntimeError('Port 4310 belongs to another checkout; stop that demo first')
            if old.get('fatal'):raise RuntimeError('Existing demo failed: '+old['fatal'])
            print('All-BR demo already active: http://127.0.0.1:4310');return
        if old.get('service')=='plant-stream-python-live':raise RuntimeError('Stop the previous demo first')
    except OSError:pass
    import socket
    with socket.socket() as check:check.bind(('127.0.0.1',4310))
    source=ROOT
    run_id=datetime.now(TZ).strftime('%Y%m%d-%H%M%S')+'-'+uuid.uuid4().hex[:5]
    directory=STATE/'runs'/run_id;directory.mkdir(parents=True)
    config={'source':str(source),'project':os.environ.get('PLANT_STREAM_PROJECT','plant-stream'),'run_id':run_id,'port':4310,'directory':str(directory),
        'scope':'BR1–BR8','started_utc':datetime.now(__import__('datetime').timezone.utc).isoformat().replace('+00:00','Z')}
    compose=['docker','compose','-p',config['project'],'-f',str(source/'docker-compose.dev.yml'),'-f',str(source/'docker-compose.app.yml'),'-f',str(HERE/'app.override.yml'),'--profile','app']
    env=dict(os.environ,BACKEND_PORT=os.environ.get('BACKEND_PORT','18081'))
    with (directory/'startup.log').open('a',encoding='utf-8') as log:
        for args in (['up','-d','--no-build','--pull','never','--wait','kafka','cassandra','backend','frontend'],['run','--rm','kafka-init'],['run','--rm','cassandra-init']):
            subprocess.run([*compose,*args],cwd=source,env=env,stdout=log,stderr=subprocess.STDOUT,check=True)
    (directory/'config.json').write_text(json.dumps(config,ensure_ascii=False,indent=2),encoding='utf-8')
    with (directory/'server.stdout.log').open('ab') as out,(directory/'server.stderr.log').open('ab') as err:
        process=subprocess.Popen([sys.executable,str(Path(__file__).resolve()),'serve','--config',str(directory/'config.json')],cwd=ROOT,stdout=out,stderr=err,creationflags=HIDDEN,start_new_session=(os.name!='nt'))
    config['pid']=process.pid;CURRENT.write_text(json.dumps(config,ensure_ascii=False,indent=2),encoding='utf-8')
    print('All-BR demo booting; progress and live controls: http://127.0.0.1:4310',flush=True)


def stop_owned():
    if not CURRENT.exists():
        print('No current demo run recorded'); return
    config=json.loads(CURRENT.read_text(encoding='utf-8'))
    try:
        active=get('http://127.0.0.1:4310/api/state')
    except OSError:
        print('Demo observer already stopped'); return
    if active.get('run_id')!=config['run_id'] or active.get('project')!=config['project']:
        raise RuntimeError('Port 4310 belongs to another demo run; refusing to stop it')
    post('http://127.0.0.1:4310/api/shutdown',{})
    for _ in range(60):
        try:
            active=get('http://127.0.0.1:4310/api/state',2)
            if active.get('run_id')!=config['run_id']: break
        except OSError: break
        time.sleep(1)
    else: raise RuntimeError('Demo shutdown timed out; inspect the recorded run logs')
    print('Demo observer and its Spark workers stopped')


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('command',choices=['start','serve','stop','status']);parser.add_argument('--config',type=Path);args=parser.parse_args()
    if args.command=='start':start()
    elif args.command=='serve':serve(json.loads(args.config.read_text(encoding='utf-8')))
    elif args.command=='stop':stop_owned()
    else:print(json.dumps(get('http://127.0.0.1:4310/api/state'),ensure_ascii=False,indent=2))
