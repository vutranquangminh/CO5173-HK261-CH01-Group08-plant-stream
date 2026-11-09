"""All five contract topics from Python; deterministic training fixtures plus a real-time plant."""
import math
import time
from datetime import timedelta
import python_simulator as base

base.TOPICS = ('erp-inventory','production-plan','sensor-readings','qc-results','mes-batches')


class AllPlant(base.PythonPlant):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.mode = 'normal'
        self.batch_start = None
        self.batch_id = None
        self.last_completed_batch = None
        self.bottle_id = self.seq_base
        self.current_state = 'RUN'
        self.topic_stats = {}

    def sensor(self, ts, count, machine, reason='live'):
        degraded = reason == 'live' and self.mode == 'degrade' and machine == 'CAPPER'
        state = 'STOP' if reason == 'live' and self.mode == 'stop' and machine == 'CAPPER' else 'RUN'
        jitter = math.sin(ts.timestamp()/7)
        self.emit('sensor-readings','L1-'+machine,ts,{
            'line':'L1','machine_id':'L1-'+machine,'state':state,'bottle_count':count,
            'vibration':round((1.2 if degraded else .45)+.02*jitter,4),
            'temp':round((77 if degraded else 55)+.5*jitter,3),
            'pressure':3.2,'current':round((20 if degraded else 12)+.2*jitter,3)},reason)

    def mes(self, ts, start, end):
        batch = 'L1-'+start.strftime('%Y%m%dT%H%M%S')
        self.emit('mes-batches',batch,ts,{'batch_id':batch,'line':'L1','product':'WATER_500ML',
            'start_ts':start.isoformat(timespec='milliseconds'),
            'end_ts':end.isoformat(timespec='milliseconds') if end else None,
            'lots':[{'material':m,'lot_id':self.run_id+'-'+m} for m in base.MATERIALS]},'batch-end' if end else 'batch-start')
        return batch

    def qc(self, ts, batch, defect=False):
        self.bottle_id += 1
        self.emit('qc-results','L1',ts,{'line':'L1','bottle_id':'L1-'+str(self.bottle_id),
            'batch_id':batch,'result':'CAP' if defect else 'OK','score':.2 if defect else .99},'quality')

    def connect_and_seed(self):
        super().connect_and_seed()
        ts = base.now()
        # Recent complete training minute for BR1/3/5/6. This is explicitly synthetic historical input.
        start = ts.replace(second=0)-timedelta(minutes=4)
        batch = self.mes(start,start,None)
        for second in range(120):
            sample=start+timedelta(seconds=second)
            count=self.counter-720+6*second
            for machine in ('MIXER','FILLER','CAPPER','LABELER'):
                self.sensor(sample,count,machine,'bootstrap-history')
            for bottle in range(6):
                self.qc(sample,batch,(second*6+bottle)%10==0)
        self.mes(start+timedelta(seconds=120),start,start+timedelta(seconds=120))
        self.last_completed_batch=batch
        # Restore event-time high water and the same absolute stock snapshot after historical seed.
        ts=base.now()
        for machine in ('MIXER','FILLER','CAPPER','LABELER'): self.sensor(ts,self.counter,machine,'bootstrap-current')
        self.snapshots(ts)
        self.phase='Đã gieo đủ 5 topic; đang khởi tạo BR1–BR8'

    def control(self, action):
        if action in ('normal','stop','stall','degrade','defects'):
            with self.lock:
                self.mode=action; self.running=True; self.auto=False
                self.phase={'normal':'Sản xuất bình thường','stop':'CAPPER báo STOP → BR2',
                    'stall':'Máy RUN nhưng counter đứng → LINE_STALL BR2',
                    'degrade':'CAPPER rung/nhiệt/current cao → BR3/BR4',
                    'defects':'QC 25% lỗi → BR1/BR5/BR6'}[action]
            return
        super().control(action)

    def produce(self):
        last_second=None
        try:
            while not self.stop_event.wait(.1):
                ts=base.now()
                with self.lock:
                    if not self.running or ts==last_second: continue
                    last_second=ts
                    if self.auto:
                        phase=int((time.monotonic()-self.cycle_started)//30)%8
                        if phase!=self.last_auto_phase:
                            self.mode=('normal','normal','normal','normal','stop','stall','degrade','defects')[phase]
                            if phase<4:self.pending.append(base.SCENARIOS[phase])
                            else:self.phase=('','', '', '', 'CAPPER STOP → BR2','Counter đứng khi RUN → BR2','CAPPER suy giảm → BR3/4','QC nhiều lỗi → BR5/6')[phase]
                            self.last_auto_phase=phase
                    received,force,changed=0,False,False
                    while self.pending:
                        action=self.pending.popleft();force=True
                        if action=='shortage':
                            self.stock={m:10000. for m in base.MATERIALS};self.target=12000;changed=True
                            self.phase='Kiểm kê demo 10k / plan 12k → BR7 CRITICAL'
                        elif action=='receipt':
                            self.stock={m:s+10000 for m,s in self.stock.items()};received+=10000
                            self.phase='Nhập thêm 10k → BR7 INFO, BR8 đổi reorder'
                        elif action=='plan-up':self.target=30000;changed=True;self.phase='Plan 30k → BR7 CRITICAL'
                        elif action=='plan-down':self.target=8000;changed=True;self.phase='Plan 8k → BR7 INFO'
                    made=0 if self.mode in ('stop','stall') else self.rate
                    self.counter+=made;self.stock={m:max(0.,s-made) for m,s in self.stock.items()}
                    for machine in ('MIXER','FILLER','CAPPER','LABELER'):self.sensor(ts,self.counter,machine)
                    if self.batch_start is None:
                        self.batch_start=ts;self.batch_id=self.mes(ts,ts,None)
                    elif (ts-self.batch_start).total_seconds()>=60:
                        self.mes(ts,self.batch_start,ts);self.last_completed_batch=self.batch_id
                        self.batch_start=ts;self.batch_id=self.mes(ts,ts,None)
                    for bottle in range(made):self.qc(ts,self.batch_id,self.mode=='defects' and (self.bottle_id+1)%4==0)
                    if changed or self.last_plan_day!=ts.date():self.publish_plans(ts)
                    if force or ts.second%5==0:self.snapshots(ts,received)
        except Exception as error:
            with self.lock:self.running=False;self.errors.append('Python all-BR producer: '+str(error))

    def snapshot(self):
        state=super().snapshot()
        state.update(mode=self.mode,batch_id=self.batch_id,last_completed_batch=self.last_completed_batch,topics=list(base.TOPICS))
        return state
