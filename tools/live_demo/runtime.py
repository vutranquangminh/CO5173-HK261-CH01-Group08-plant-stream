"""Portable process, Docker and observation helpers for the all-BR local demo."""
import json
import os
import subprocess
import threading
from datetime import datetime, timedelta
from pathlib import Path
from urllib.request import Request, urlopen
from python_simulator import TZ

HERE=Path(__file__).resolve().parent
ROOT=HERE.parent.parent
STATE=ROOT/'data/live-demo'
CURRENT=STATE/'current.json'
HIDDEN=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0

def get(url,timeout=5):
    with urlopen(url,timeout=timeout) as response:return json.load(response)

def post(url,value):
    with urlopen(Request(url,data=json.dumps(value).encode(),headers={'Content-Type':'application/json'}),timeout=10) as response:return json.load(response)

class Demo:
    def __init__(self,config):
        self.config=config;self.source=Path(config['source']);self.directory=Path(config['directory'])
        self.lock=threading.RLock();self.stop=threading.Event();self.b_requested=threading.Event()
        self.ready=False;self.phase='Connecting to the demo';self.fatal=None
        self.api={};self.cassandra={};self.spark={};self.b_state={'busy':False,'interval_seconds':90}
        self.followers=[]

    def command(self,args,**kwargs):
        return subprocess.run(args,cwd=self.source,env=self.env,creationflags=HIDDEN,**kwargs)

    def schedule_b(self):
        while not self.stop.is_set():
            self.b_requested.wait(90);self.b_requested.clear()
            if not self.stop.is_set():self.run_b()

    def collect_db(self,day):
        for solution,ks in (('A','plant'),('B','plant_b')):
            sql=f"SELECT JSON * FROM {ks}.inventory_now; SELECT JSON * FROM {ks}.material_forecast WHERE material='CAP' AND forecast_date>='{day+timedelta(days=1)}' AND forecast_date<='{day+timedelta(days=3)}';"
            try:
                result=self.command([*self.compose,'exec','-T','cassandra','cqlsh','--request-timeout=10','-e',sql],capture_output=True,text=True,check=True,timeout=20)
                rows=[json.loads(line.strip()) for line in result.stdout.splitlines() if line.strip().startswith('{')]
                value={'inventory':[r for r in rows if 'demand_next_8h' in r],
                    'forecast':[r for r in rows if 'forecast_date' in r],
                    'checked_at':datetime.now(TZ).isoformat(),'query':sql}
            except Exception as error:value={'error':str(error),'checked_at':datetime.now(TZ).isoformat()}
            with self.lock:self.cassandra[solution]=value

    def snapshot(self):
        plant=self.plant.snapshot()
        with self.lock:
            return {'service':'plant-stream-python-live','run_id':self.config['run_id'],'ready':self.ready,
                'phase':self.phase,'fatal':self.fatal,'day':str(datetime.now(TZ).date()),'at':datetime.now(TZ).isoformat(),
                'source':str(self.source),'project':self.config['project'],'directory':str(self.directory),
                'plant':plant,'api':dict(self.api),'cassandra':dict(self.cassandra),'spark':dict(self.spark),'batch_b':dict(self.b_state)}

    def shutdown(self):
        self.stop.set();self.b_requested.set();self.plant.close()
        result=self.command(['docker','ps','-aq','--filter','label=plant-stream.demo.run='+self.config['run_id']],capture_output=True,text=True)
        ids=result.stdout.split()
        if ids:
            self.command(['docker','stop','-t','15',*ids],capture_output=True)
            self.command(['docker','rm',*ids],capture_output=True)
        for process,output in self.followers:
            if process.poll() is None:process.terminate()
            output.close()
