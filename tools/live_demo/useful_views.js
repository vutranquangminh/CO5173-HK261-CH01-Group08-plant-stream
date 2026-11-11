(function(){
  const own=(s,sol,section)=>s?.live?.[sol]?.[section]?.data?.snapshot||{};
  const alertRows=(s,sol,section)=>s?.live?.[sol]?.[section]?.data?.alerts?.items||[];
  function rowsFor(table,s,sol='A',br=0){
    const p=own(s,sol,'production'),m=own(s,sol,'maintenance'),q=own(s,sol,'quality'),v=own(s,sol,'supply');let rows=[];
    if(table==='oee_by_line')rows=(p.oee||[]).filter(r=>r.line==='L1'&&(!r.day||r.day===s.day));
    if(table==='machine_health')rows=(m.health||[]).filter(r=>r.machineId==='L1-CAPPER');
    if(table==='repair_plan')rows=m.repair?.items||[];
    if(table==='defect_rate')rows=q.defects||[];
    if(table==='defective_bottles')rows=q.bottles||[];
    if(table==='batch_trace')rows=q.trace?[q.trace]:[];
    if(table==='inventory_now')rows=v.inventory||[];
    if(table==='material_forecast')rows=v.forecast||[];
    if(table==='alerts'){
      const values=['production','maintenance','quality','supply'].flatMap(section=>alertRows(s,sol,section));
      rows=[...new Map(values.map(r=>[r.target+'|'+r.ts+'|'+r.kind,r])).values()];
      if(br===2)rows=rows.filter(r=>r.br==='BR2'&&r.target==='L1-CAPPER');
      if(br===5)rows=rows.filter(r=>r.br==='BR5'&&r.target==='L1');
      if(br===7)rows=rows.filter(r=>r.br==='BR7'&&r.target==='CAP');
      rows.sort((a,b)=>b.ts.localeCompare(a.ts));
    }
    return rows.slice(0,table==='inventory_now'||table==='material_forecast'?3:5);
  }
  globalThis.PlantUsefulData={rowsFor};
  if(typeof document==='undefined')return;
  const el=id=>document.getElementById(id),n=(v,d=0)=>v==null?'—':new Intl.NumberFormat('vi-VN',{maximumFractionDigits:d}).format(v),pc=v=>v==null?'—':n(v*100,1)+'%',dt=v=>v?new Intl.DateTimeFormat('vi-VN',{timeZone:'Asia/Ho_Chi_Minh',dateStyle:'short',timeStyle:'medium'}).format(new Date(v)):'—';
  let latest=typeof state!=='undefined'?state:null;
  function readable(table,rows){return rows.map(r=>{
    if(table==='oee_by_line')return {'Phút (giờ VN)':dt(r.minuteTs),'Dây chuyền':r.line,'Thời gian chạy (A)':pc(r.availability),'Tốc độ (P)':pc(r.performance),'Chất lượng (Q)':pc(r.quality),'OEE':pc(r.oee)};
    if(table==='alerts')return {'Thời điểm (VN)':dt(r.ts),'Chức năng':r.br,'Máy / vật tư':r.target,'Sự kiện':r.kind,'Mức độ':r.severity,'Nội dung':r.message};
    if(table==='machine_health')return {'Phút (VN)':dt(r.ts),'Máy':r.machineId,'Health / 100':n(r.health,1),'z rung':n(r.zVibration,2),'z nhiệt':n(r.zTemp,2),'z dòng':n(r.zCurrent,2)};
    if(table==='repair_plan')return {'Hạng':r.rank,'Máy':r.machineId,'Risk (0–1)':n(r.risk,3),'Health / 100':n(r.healthNow,1),'Đề xuất dừng':dt(r.nextStopTs),'Lý do':r.reason};
    if(table==='defect_rate')return {'Phút (VN)':dt(r.minuteTs),'Dây chuyền':r.line,'Chai lỗi':n(r.defects),'Tổng QC':n(r.total),'Tỷ lệ lỗi':pc(r.defectRate)};
    if(table==='defective_bottles')return {'Thời điểm (VN)':dt(r.ts),'Mã chai':r.bottleId,'Mã lô':r.batchId,'Lỗi':r.result};
    if(table==='batch_trace')return {'Lô hoàn tất':r.batchId,'Kết thúc (VN)':dt(r.endTs),'Số chai':n(r.bottlesTotal),'Chai lỗi':n(r.defects),'Máy rung cao nhất':r.worstMachine,'Lô vật tư':Object.entries(r.lots||{}).map(([k,v])=>k+': '+v).join(' · ')};
    if(table==='inventory_now')return {'Vật tư':r.material,'Tồn kho':n(r.qtyOnHand),'Nhu cầu 8 giờ':n(r.demandNext8h),'Thiếu / đủ':r.qtyOnHand==null||r.demandNext8h==null?'—':r.qtyOnHand<r.demandNext8h?'THIẾU':'ĐỦ','Dự trữ an toàn':n(r.reorderPoint),'Cập nhật (VN)':dt(r.lastEventTs)};
    if(table==='material_forecast')return {'Ngày dự báo':r.forecastDate,'Vật tư':r.material,'MA7/ngày':n(r.ma7Daily),'Nhu cầu dự báo':n(r.forecastQty),'Tồn kho':n(r.qtyOnHand),'Ngày đặt hàng':r.reorderDate};
    return r;
  });}
  function draw(container,rows){container.replaceChildren();if(!rows.length){container.textContent='Chưa có kết quả cho lựa chọn này.';return;}let table=document.createElement('table'),head=document.createElement('tr');const keys=Object.keys(rows[0]);keys.forEach(k=>{let cell=document.createElement('th');cell.textContent=k;head.append(cell);});table.append(head);rows.forEach(row=>{let tr=document.createElement('tr');keys.forEach(k=>{let cell=document.createElement('td');cell.textContent=row[k]??'—';tr.append(cell);});table.append(tr);});container.append(table);}
  const tools=document.createElement('section');tools.className='panel';tools.innerHTML='<h2>Mở công cụ riêng</h2><p><a href="http://localhost:8089" target="_blank">Kafka Console · topic và message ↗</a> &nbsp; <a href="http://localhost:4041" target="_blank">Spark UI · job, SQL, streaming ↗</a> &nbsp; <a href="/simulator" target="_blank">Python simulator · điều khiển và dữ liệu nguồn ↗</a> &nbsp; <a href="/cassandra" target="_blank">Cassandra · kết quả theo bộ lọc ↗</a></p>';
  document.querySelector('nav').after(tools);
  const kafka=el('kafka');if(kafka){const link=document.createElement('p');link.innerHTML='<a href="http://localhost:8089" target="_blank">Mở Kafka Console riêng để duyệt Topics → Messages ↗</a>';kafka.querySelector('h2').after(link);}
  const rawRead=el('read-db')?.onclick;
  if(el('read-db')){el('read-db').textContent='Xem kết quả đúng bộ lọc';el('read-db').onclick=()=>{
    const table=el('table').value,sol=el('solution').value;
    if(table==='machine_baseline')return rawRead?.();
    const rows=rowsFor(table,latest,sol);draw(el('db-table'),readable(table,rows));
    el('db-status').textContent='Solution '+sol+' · '+latest.day+' · '+(table==='machine_health'?'L1-CAPPER':'L1 / vật tư đang chọn')+' · '+rows.length+' bản ghi';
    el('db-json').textContent=JSON.stringify({source:'Cassandra qua Spring API',solution:sol,day:latest.day,table,items:rows},null,2);
  };}
  if(el('walk-cql')){
    el('walk-cql').textContent='Xem bản ghi của bước này';el('walk-cql-details').querySelector('summary').textContent='Bản ghi đúng chức năng, ngày và đối tượng';
    const holder=document.createElement('div');holder.className='scroll';el('walk-cql-json').before(holder);el('walk-cql-json').hidden=true;
    el('walk-cql').onclick=()=>{const br=Number(el('walk-title').textContent.match(/BR(\d)/)?.[1]||1),step=globalThis.PlantWalkthroughRules.steps[br-1],rows=rowsFor(step.table,latest,'A',br);draw(holder,readable(step.table,rows));el('walk-cql-details').open=true;};
  }
  const simulator=document.createElement('div');simulator.innerHTML='<h3>Python vừa phát gì?</h3><div class="scroll" id="useful-simulator-table"></div>';el('simulator').append(simulator);
  const previous=render;render=function(s){previous(s);latest=s;const items=Object.values(s.plant.latest_sent||{}).map(r=>({'Topic':r.topic,'Đối tượng':r.key,'Thời điểm (VN)':dt(r.value?.ts),'Đã ACK offset':r.offset,'Dữ liệu chính':r.topic==='sensor-readings'?'Counter '+n(r.value.bottle_count)+' · '+r.value.state:r.topic==='qc-results'?r.value.result+' · chai '+r.value.bottle_id:r.topic==='erp-inventory'?r.value.material+' · stock '+n(r.value.qty_on_hand):r.topic==='production-plan'?'Plan '+n(r.value.target_bottles)+' chai/ca':r.value.batch_id+' · '+(r.value.end_ts?'đã đóng':'đang chạy')}));draw(el('useful-simulator-table'),items);};
  if(latest)render(latest);
})();
