(function () {
  const steps = [
    {br:1,section:'production',title:'Đo hiệu suất sản xuất (OEE)',button:'Cho dây chuyền chạy bình thường',actions:['normal'],topic:'sensor-readings',table:'oee_by_line',
      why:'Một dây chuyền có thể đang RUN nhưng chưa đạt tốc độ hoặc có nhiều chai lỗi. OEE kết hợp cả ba mặt: Availability × Performance × Quality.',
      expected:'Counter LABELER tăng. Với tốc độ demo 6 chai/giây và định mức BR1 mặc định 10 chai/giây, một phút chạy bình thường cho A = 100%, P = 60%, Q = 100%, OEE = 60%. Phút đang chuyển chế độ có thể còn trộn dữ liệu cũ.',
      wait:'Thường cần một vài microbatch. Các giá trị là theo cửa sổ phút, không phải phép đo tức thời.',
      learn:'A = giây RUN / giây quan sát. P = sản lượng / (giây RUN × tốc độ định mức). Số 10 là cấu hình RATED_SPEED mặc định của BR1, đơn vị chai/giây; vì thế 17 × 10 = 170 chai định mức trong 17 giây. Python đang sản xuất 6 chai/giây nên khi chạy đều P = 6/10 = 60%. Q = chai OK / chai QC. OEE = A × P × Q.'},
    {br:2,section:'production',title:'Phát hiện máy dừng',button:'Tạo một lần RUN → STOP mới',actions:['normal','wait-run','stop'],topic:'sensor-readings',table:'alerts',
      why:'Khi một máy báo STOP, người vận hành cần biết máy nào vừa dừng, thay vì chỉ thấy sản lượng giảm.',
      expected:'Consumer Kafka đọc được CAPPER ở trạng thái STOP. Alert mới có BR2, kind MACHINE_STOP và target L1-CAPPER. Counter dây chuyền đứng lại.',
      wait:'Chờ bản tin STOP đi qua Kafka và một vài microbatch. Alert cũ vẫn nằm trong lịch sử.',
      learn:'BR2 nhớ trạng thái trước đó để nhận ra chuyển RUN → STOP. Một luật khác là LINE_STALL: mọi máy RUN nhưng counter không tăng quá 10 giây; có thể thử thêm bằng nút ở trang tổng quan.'},
    {br:3,section:'maintenance',title:'Phát hiện máy đang suy giảm',button:'Tăng rung, nhiệt và dòng CAPPER',actions:['degrade'],topic:'sensor-readings',table:'machine_health',
      why:'Máy chưa STOP vẫn có thể đang xuống sức. BR3 so sánh tín hiệu hiện tại với baseline khỏe mạnh đã học khi khởi tạo.',
      expected:'Vibration/temp/current CAPPER tăng trong Kafka; health CAPPER giảm dưới 75 trong một kết quả mới. Các máy còn lại không được chủ động tăng tín hiệu.',
      wait:'Health lấy trung bình theo phút: kết quả có thể cần hàng chục giây để phản ánh đủ thay đổi.',
      learn:'z-score đo độ lệch so với mean/std baseline. Health = clamp(100 − 10 × max |z|, 0, 100). Baseline được giữ cố định trong phiên để không học lại chính sự cố này thành “bình thường”.'},
    {br:4,section:'maintenance',title:'Ưu tiên kế hoạch bảo trì',button:'Giữ CAPPER suy giảm và yêu cầu tính kế hoạch',actions:['degrade','sync-b'],topic:'sensor-readings',table:'repair_plan',
      why:'Một con số health thấp chưa trả lời nên sửa máy nào trước. BR4 kết hợp sức khỏe hiện tại, xu hướng giảm và lịch sử bảo trì.',
      expected:'Sau lượt tính mới, CAPPER lên hạng 1 với risk ≥ 0,4 và có đề xuất dừng kế tiếp. Hãy so planTs/writeTs mới với thời điểm bạn bấm nút.',
      wait:'BR4 là batch, không tức thời. Nút yêu cầu lượt B rồi cập nhật kế hoạch A; có thể mất 1–5 phút tùy lượt đang chạy.',
      learn:'Risk gồm 50% mức health kém, 30% độ dốc suy giảm và 20% thời gian từ lần bảo trì. Demo có lịch sử bảo trì synthetic 60 ngày; risk đủ cao sẽ đề xuất một mốc dừng theo ca.'},
    {br:5,section:'quality',title:'Phát hiện tỷ lệ chai lỗi tăng',button:'Bật tình huống khoảng 25% chai lỗi',actions:['defects'],topic:'qc-results',table:'defect_rate',
      why:'QC kiểm tra từng chai, còn người quản lý cần biết tỷ lệ lỗi của cả cửa sổ sản xuất có vượt ngưỡng hay không.',
      expected:'Kafka xuất hiện QC result CAP cùng các chai OK. Defect rate của cửa sổ mới vượt ngưỡng 5%; có alert BR5 DEFECT_RATE_HIGH.',
      wait:'Khoảng 25% là tỷ lệ nguồn của tình huống. Tỷ lệ cả phút có thể khác 25% vì còn trộn chai bình thường trước đó.',
      learn:'BR5 nhóm QC theo line/phút, tính defects/total và lưu các chai lỗi. Số QC cũng đi vào thành phần Quality của OEE ở BR1.'},
    {br:6,section:'quality',title:'Truy xuất một lô đã hoàn tất',button:'Sản xuất lô có lỗi và chờ lô đóng',actions:['defects'],topic:'mes-batches',table:'batch_trace',
      why:'Sau khi thấy tỷ lệ lỗi cao, cần truy ngược lô đó dùng vật tư nào và đã chạy trong điều kiện máy ra sao.',
      expected:'Một lô đóng sau lúc bấm nút có bottlesTotal > 0, defects > 0 và lots của CAP/BOTTLE/LABEL. Kết quả cho biết nhiệt/rung trung bình và máy có rung trung bình cao nhất.',
      wait:'Lô demo dài 60 giây. Lô đang chạy có end_ts = null, nên phải chờ lô đóng rồi Spark join QC và sensor.',
      learn:'BR6 join theo batch/line và khoảng start ≤ ts < end. “Worst machine” là dấu hiệu để điều tra, chưa phải kết luận nhân quả. Nút mở lô trên UI dùng đúng batch ID đã tính, không chọn một lô khác thay thế.'},
    {br:7,section:'supply',title:'Từ thiếu vật tư đến nhập bù',button:'Tạo thiếu: stock 10.000 / plan 12.000',actions:['normal','shortage'],second:'Nhập thêm 10.000 mỗi vật tư',secondActions:['receipt'],topic:'erp-inventory',table:'inventory_now',
      why:'Một kho còn nhiều hàng vẫn có thể không đủ cho kế hoạch 8 giờ tới. BR7 đối chiếu tồn kho với nhu cầu theo BOM.',
      expected:'Lần 1: CAP khoảng 10.000, nhu cầu 12.000, alert CRITICAL. Sau khi thấy đạt, bấm nhập bù: tồn kho khoảng 20.000, lớn hơn nhu cầu và alert mới INFO.',
      wait:'Counter vẫn chạy nên stock giảm dần; không yêu cầu đúng 10.000/20.000 tại giây đọc màn hình.',
      learn:'BOM demo cần 1 CAP + 1 BOTTLE + 1 LABEL/chai. ERP gửi snapshot tuyệt đối đã bao gồm phiếu nhập; Spark không cộng receipt thêm lần nữa. Nút đầu là kiểm kê/reset kịch bản có chủ đích.'},
    {br:8,section:'supply',title:'Dự báo và đổi ngày đặt hàng',button:'Đặt mốc tồn kho khoảng 10.000',actions:['normal','shortage'],second:'Nhập thêm 10.000 và so ngày đặt hàng',secondActions:['receipt'],topic:'erp-inventory',table:'material_forecast',
      why:'BR7 trả lời có thiếu trong kế hoạch gần hay không; BR8 giúp ước lượng nhu cầu và thời điểm cần đặt hàng tiếp.',
      expected:'Ghi lại MA7 và reorderDate ở mốc 10.000. Nhập thêm 10.000: MA7 giữ nguyên trong cùng ngày, forecast cho 3 ngày vẫn theo MA7, còn reorderDate lùi xa hơn.',
      wait:'Seed 7 ngày ban đầu cho MA7 = 1.100/ngày. Đổi ERP không tạo thêm một ngày sản lượng, nên không làm MA7 nhảy ngay.',
      learn:'MA7 dùng 7 ngày hoàn tất. Số ngày còn lại xấp xỉ floor((stock − safetyStock)/MA7 − leadTime), chặn dưới ở 0. Demo safety = 2.000 và lead time = 2 ngày. Với khoảng 10k → 20k, ngày đặt hàng thường dời thêm khoảng 9 ngày.'}
  ];
  const frame=(s,section)=>s.live?.A?.[section];
  const data=(s,section)=>frame(s,section)?.data?.snapshot||{};
  const alerts=(s,section)=>frame(s,section)?.data?.alerts?.items||[];
  const cap=s=>data(s,'supply').inventory?.find(r=>r.material==='CAP')||{};
  const health=s=>data(s,'maintenance').health?.slice().sort((a,b)=>b.ts.localeCompare(a.ts))[0]||{};
  const fresh=(value,at)=>value && Date.parse(value)>=Date.parse(at);
  function evaluate(br,s,p) {
    if(!p?.issued)return false;
    const envelope=frame(s,steps[br-1]?.section);
    if(envelope?.meta?.source!=='cassandra'||envelope?.meta?.solution!=='A')return false;
    const at=p.issued;
    if(br===1){const r=data(s,'production').oee?.[0];return !!r && fresh(r.lastEventTs,at) && s.plant.counter>p.counter && [r.oee,r.availability,r.performance,r.quality].every(Number.isFinite) && Math.abs(r.oee-r.availability*r.performance*r.quality)<.001;}
    if(br===2)return alerts(s,'production').some(r=>r.br==='BR2'&&r.kind==='MACHINE_STOP'&&r.target==='L1-CAPPER'&&fresh(r.ts,at));
    if(br===3){const r=health(s);return fresh(r.lastEventTs,at)&&r.health<75;}
    if(br===4)return (data(s,'maintenance').repair?.items||[]).some(r=>r.rank===1&&r.machineId==='L1-CAPPER'&&r.risk>=.4&&fresh(r.writeTs,at));
    if(br===5)return (data(s,'quality').defects||[]).some(r=>r.defectRate>.05&&fresh(r.lastEventTs,at))&&alerts(s,'quality').some(r=>r.br==='BR5'&&r.kind==='DEFECT_RATE_HIGH'&&r.value>.05&&fresh(r.writeTs,at));
    if(br===6){const r=data(s,'quality').trace;return !!r&&fresh(r.endTs,at)&&fresh(r.writeTs,at)&&r.bottlesTotal>0&&r.defects>0&&['CAP','BOTTLE','LABEL'].every(m=>r.lots?.[m]);}
    if(br===7){const r=cap(s),severity=p.phase===2?'INFO':'CRITICAL';return fresh(r.lastEventTs,at)&&r.demandNext8h===12000&&(p.phase===2?r.qtyOnHand>12000:r.qtyOnHand<12000)&&alerts(s,'supply').some(a=>a.br==='BR7'&&a.severity===severity&&fresh(a.ts,at));}
    if(br===8){const rows=data(s,'supply').forecast||[],r=rows[0];return rows.length===3&&r.ma7Daily>0&&rows.every(x=>x.ma7Daily===r.ma7Daily&&x.forecastQty===r.ma7Daily&&fresh(x.generatedTs,at))&&(p.phase===2?r.qtyOnHand>15000&&r.ma7Daily===p.ma7&&r.reorderDate>p.reorder:r.qtyOnHand<11000&&r.qtyOnHand>8000);}
    return false;
  }
  globalThis.PlantWalkthroughRules={steps,evaluate};
  if(typeof document==='undefined'||new URLSearchParams(location.search).get('view')!=='walkthrough')return;

  const find=id=>document.getElementById(id),escape=value=>String(value??'—').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const number=(n,d=0)=>n==null?'—':new Intl.NumberFormat('vi-VN',{maximumFractionDigits:d}).format(n),percent=n=>n==null?'—':number(n*100,1)+'%';
  document.querySelectorAll('[data-page]').forEach(p=>p.classList.add('hidden'));
  document.querySelectorAll('nav a').forEach(a=>a.classList.toggle('active',new URL(a.href).searchParams.get('view')==='walkthrough'));
  const style=document.createElement('style');style.textContent='.walk-tabs{display:flex;gap:7px;flex-wrap:wrap}.walk-tabs button{min-width:85px}.walk-tabs .selected{border-color:#6de5b3;background:#245b50}.walk-grid{display:grid;grid-template-columns:1fr 1fr;gap:18px}.walk-expect{background:#16392f;border-left:3px solid #6de5b3;border-radius:8px;padding:17px}.walk-live{background:#172c46;border-radius:8px;padding:17px}.walk-flow{display:grid;grid-template-columns:repeat(6,1fr);gap:8px}.walk-node{border:1px solid #365372;border-radius:8px;padding:12px;font-size:13px}.walk-node b{display:block;color:#6de5b3;margin-bottom:6px}.walk-evidence{border:1px solid #476e60;border-radius:8px;padding:12px;white-space:pre-wrap}.walk-nav{display:flex;justify-content:space-between;gap:12px;margin-top:18px}@media(max-width:950px){.walk-flow{grid-template-columns:repeat(3,1fr)}}@media(max-width:650px){.walk-grid{grid-template-columns:1fr}.walk-flow{grid-template-columns:repeat(2,1fr)}}';document.head.append(style);
  const host=document.createElement('section');host.className='panel';host.id='walkthrough';host.innerHTML='<span class="badge">HƯỚNG DẪN THỰC HÀNH · SOLUTION A · 8 BƯỚC</span><h2>Bấm → dự đoán → nhìn dữ liệu → giải thích</h2><p class="muted">Mỗi bước chỉ đạt khi thấy kết quả mới sau lúc bạn bấm. Trang không tự coi dữ liệu cũ là bằng chứng. Bạn có thể chọn bước bất kỳ; các bước 7/8 có hai lần bấm để so trước và sau.</p><div class="walk-tabs" id="walk-tabs"></div><hr style="border-color:#2b435e;margin:20px 0"><h1 id="walk-title"></h1><p id="walk-why"></p><div class="walk-grid"><div class="walk-expect"><h3>Trước khi bấm · Bạn nên thấy gì?</h3><p id="walk-expected"></p><small id="walk-wait"></small></div><div class="walk-live"><h3>Số liệu thực đang chạy</h3><div id="walk-metrics"></div><small id="walk-observed"></small></div></div><p><button class="primary" id="walk-start"></button><button id="walk-second" hidden></button></p><p class="good" id="walk-result" role="status"></p><div class="walk-evidence" id="walk-evidence" hidden></div><h3>Nhìn dữ liệu qua từng chặng</h3><div class="walk-flow" id="walk-flow"></div><p><button id="walk-cql">Đọc mẫu bảng Cassandra</button><a id="walk-open" target="_blank">Mở đúng trang UI riêng ↗</a></p><details id="walk-cql-details"><summary>Mẫu CQL chỉ đọc, tối đa 30 hàng</summary><pre id="walk-cql-json"></pre></details><h3>Vì sao lại ra kết quả đó?</h3><p class="note" id="walk-learn"></p><div class="walk-nav"><button id="walk-back">← Bước trước</button><span id="walk-count"></span><button class="primary" id="walk-next">Bước tiếp →</button></div><h3>Đối chiếu ngay trên Angular thật</h3><p class="muted" id="walk-ui-note"></p><div id="walk-ui-slot"></div>';
  find('simulator').before(host);find('walk-ui-slot').append(find('ui'));
  let selected=0,progress=steps.map(()=>({})),run=null,current=null,busy=false,lastFrameUrl='';
  const tabs=find('walk-tabs');steps.forEach((step,i)=>{let b=document.createElement('button');b.onclick=()=>select(i);tabs.append(b);});
  function metrics(s,br){
    const p=data(s,'production'),m=data(s,'maintenance'),q=data(s,'quality'),v=data(s,'supply'),i=cap(s),f=v.forecast?.[0],h=health(s),r=m.repair?.items?.[0],t=q.trace,o=p.oee?.[0],d=q.defects?.[0];
    if(br===1)return [['Counter',number(s.plant.counter)],['OEE',percent(o?.oee)],['Availability / Performance / Quality',[o?.availability,o?.performance,o?.quality].map(percent).join(' / ')],['Event / write',o?.lastEventTs+' / '+o?.writeTs]];
    if(br===2){const a=alerts(s,'production').find(a=>a.br==='BR2');return [['Mode simulator',s.plant.mode],['Counter',number(s.plant.counter)],['Alert BR2 mới nhất',a?.kind+' · '+a?.target],['Event time',a?.ts]];}
    if(br===3)return [['Health CAPPER',number(h.health,1)],['z vibration / temp / current',[h.zVibration,h.zTemp,h.zCurrent].map(x=>number(x,2)).join(' / ')],['Event / write',h.lastEventTs+' / '+h.writeTs]];
    if(br===4)return [['Hạng 1',r?.machineId],['Risk / health',number(r?.risk,3)+' / '+number(r?.healthNow,1)],['Độ dốc health/giờ',number(r?.healthSlope24h,1)],['Plan time',m.repair?.planTs],['Dừng đề xuất',r?.nextStopTs]];
    if(br===5)return [['Defect rate',percent(d?.defectRate)],['Lỗi / tổng chai',number(d?.defects)+' / '+number(d?.total)],['Cửa sổ phút',d?.minuteTs],['Event / write',d?.lastEventTs+' / '+d?.writeTs]];
    if(br===6)return [['Batch đã tính',t?.batchId],['Chai / lỗi',number(t?.bottlesTotal)+' / '+number(t?.defects)],['Lots',t?.lots?Object.entries(t.lots).map(([k,v])=>k+': '+v).join(' · '):'—'],['Máy rung cao nhất',t?.worstMachine],['Kết thúc lô / write',t?.endTs+' / '+t?.writeTs]];
    if(br===7)return [['Stock CAP',number(i.qtyOnHand)],['Nhu cầu 8h',number(i.demandNext8h)],['Tình trạng',i.qtyOnHand==null?'—':i.qtyOnHand<i.demandNext8h?'THIẾU':'ĐỦ'],['Alert mới nhất',alerts(s,'supply').find(a=>a.br==='BR7')?.severity],['Event / write',i.lastEventTs+' / '+i.writeTs]];
    return [['MA7',number(f?.ma7Daily)+'/ngày'],['Stock dùng dự báo',number(f?.qtyOnHand)],['Ngày đặt hàng',f?.reorderDate],['Ba ngày dự báo',(v.forecast||[]).map(r=>r.forecastDate+': '+number(r.forecastQty)).join(' · ')],['Generated / write',f?.generatedTs+' / '+f?.writeTs]];
  }
  function persist(){if(!run)return;try{localStorage.setItem('plant-stream-walkthrough',JSON.stringify({run,selected,progress}));}catch{/* Progress persistence is optional. */}}
  function select(index){selected=Math.max(0,Math.min(7,index));find('walk-title').textContent='Bước '+(selected+1)+' / 8 · BR'+steps[selected].br+' · '+steps[selected].title;find('walk-why').textContent=steps[selected].why;find('walk-expected').textContent=steps[selected].expected;find('walk-wait').textContent=steps[selected].wait;find('walk-learn').textContent=steps[selected].learn;find('walk-start').textContent=steps[selected].button;find('walk-second').textContent=steps[selected].second||'';find('walk-second').hidden=!steps[selected].second;find('walk-cql-json').textContent='';persist();if(current)update(current);}
  async function perform(second){if(!current?.ready||busy)return;const step=steps[selected],p=progress[selected];if(second&&!p.firstDone)return;busy=true;const issued=new Date().toISOString();if(!second)progress[selected]={issued,counter:current.plant.counter,phase:1};else{p.issued=issued;p.phase=2;p.done=false;}
    find('walk-result').textContent='Đang gửi lệnh qua simulator…';
    try{for(const action of(second?step.secondActions:step.actions)){if(action==='wait-run'){const deadline=Date.now()+60000;while(!current.plant.kafka_tail?.some(x=>x.topic==='sensor-readings'&&x.key==='L1-CAPPER'&&x.value.state==='RUN'&&fresh(x.value.ts,issued))){if(Date.now()>deadline)throw Error('Chưa thấy CAPPER RUN qua Kafka. Hãy chạy lại bước này.');await new Promise(resolve=>setTimeout(resolve,250));}continue;}let response=await fetch('/api/control',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action})});const result=await response.json();if(!response.ok)throw Error(result.error||'Không gửi được lệnh');}find('walk-result').textContent='Đã nhận lệnh. Chờ quan sát kết quả mới qua Kafka → Spark → Cassandra → SSE.';persist();}catch(e){find('walk-result').textContent=e.message;}finally{busy=false;if(current)update(current);}}
  function update(s){
    current=s;if(run!==s.run_id){run=s.run_id;progress=steps.map(()=>({}));try{const saved=JSON.parse(localStorage.getItem('plant-stream-walkthrough')||'null');if(saved?.run===run&&Array.isArray(saved.progress)&&saved.progress.length===8){progress=saved.progress;selected=Number(saved.selected)||0;}}catch{}select(selected);return;}
    const step=steps[selected],p=progress[selected],values=metrics(s,step.br),envelope=frame(s,step.section);
    if(!p.done&&!(p.firstDone&&p.phase===1)&&evaluate(step.br,s,p)){
      const evidence=values.map(([k,v])=>k+': '+v).join('\n');
      if(step.second&&p.phase===1){p.firstDone=true;if(step.br===8){const f=data(s,'supply').forecast[0];p.ma7=f.ma7Daily;p.reorder=f.reorderDate;}p.firstEvidence=evidence;}
      else{p.done=true;p.completedAt=s.at;p.evidence=evidence;}
      persist();
    }
    find('walk-metrics').innerHTML=values.map(([k,v])=>'<p><small>'+escape(k)+'</small><br><strong>'+escape(v)+'</strong></p>').join('');find('walk-observed').textContent='SSE từ '+(envelope?.meta?.source||'đang chờ')+' · '+(envelope?.timestamp||'—');
    const buttons=tabs.querySelectorAll('button');buttons.forEach((b,i)=>{b.textContent=(progress[i].done?'✓ ':'')+'BR'+(i+1);b.classList.toggle('selected',i===selected);});
    find('walk-start').disabled=!s.ready||busy;find('walk-second').disabled=!p.firstDone||busy;find('walk-next').disabled=!p.done||selected===7;find('walk-back').disabled=selected===0;find('walk-count').textContent=progress.filter(p=>p.done).length+' / 8 bước đã quan sát đạt';
    find('walk-result').textContent=p.done?'✓ Đã quan sát đạt sau khi bấm · '+p.completedAt:p.firstDone&&p.phase===1?'✓ Đã thấy mốc đầu. Bấm nút thứ hai để so kết quả sau thay đổi.':p.issued?'Đang chờ kết quả phù hợp, mới hơn '+p.issued+'. '+step.wait:'Chưa chạy bước này. Đọc expected rồi bấm nút xanh.';
    find('walk-evidence').hidden=!p.firstEvidence&&!p.evidence;find('walk-evidence').textContent=(p.firstEvidence?'MỐC ĐẦU ĐÃ QUAN SÁT\n'+p.firstEvidence+'\n\n':'')+(p.evidence?'KẾT QUẢ ĐẠT\n'+p.evidence:'');
    const k=step.br===2?s.plant.kafka_tail?.find(x=>x.topic==='sensor-readings'&&x.key==='L1-CAPPER'):s.plant.latest_kafka?.[step.topic],ack=s.plant.latest_sent?.[step.topic];
    const row=step.br===1?data(s,'production').oee?.[0]:step.br===3?health(s):step.br===4?data(s,'maintenance').repair?.items?.[0]:step.br===5?data(s,'quality').defects?.[0]:step.br===6?data(s,'quality').trace:step.br===7?cap(s):step.br===8?data(s,'supply').forecast?.[0]:alerts(s,'production').find(a=>a.br==='BR2');
    const nodes=[['① Python','Mode: '+s.plant.mode+' · counter '+number(s.plant.counter)+' · ACK offset '+(ack?.offset??'—')],['② Kafka',step.topic+' · partition '+(k?.partition??'—')+' · offset '+(k?.offset??'—')+' · '+(step.br===2?k?.value?.state:k?.value?.result||k?.value?.material||k?.value?.batch_id||k?.value?.machine_id||'')],['③ Spark Java',step.br===4?'Chờ lượt batch cập nhật repair_plan':'Nhóm streaming A · xem writeTs ở kết quả kế bên'],['④ Cassandra',step.table+' · writeTs '+(row?.writeTs||'chưa có')],['⑤ Spring SSE','source '+(envelope?.meta?.source||'—')+' · '+(envelope?.timestamp||'chờ push')],['⑥ Angular','Trang '+step.section+' nhận cùng DTO qua SSE; đối chiếu phía dưới']];find('walk-flow').innerHTML=nodes.map(([k,v])=>'<div class="walk-node"><b>'+escape(k)+'</b>'+escape(v)+'</div>').join('');
    let url='http://127.0.0.1:8088/'+step.section;if(step.br===6&&data(s,'quality').trace?.batchId)url+='?batch='+encodeURIComponent(data(s,'quality').trace.batchId);find('walk-open').href=url;
    // Keep the completed trace fixed once demonstrated; normal metrics continue updating via SSE.
    const chosenUrl=step.br===6&&p.done&&p.frameUrl?p.frameUrl:url;if(chosenUrl!==lastFrameUrl){find('ui').src=chosenUrl;lastFrameUrl=chosenUrl;}if(step.br===6&&p.done&&!p.frameUrl){p.frameUrl=url;persist();}
    find('walk-ui-note').textContent='Đây là UI Angular thật cho '+step.section+'. '+(step.br===6?'Đang mở đúng mã lô đã quan sát.':'Bộ lọc mặc định A; metrics/alert tự cập nhật qua SSE.')+(step.br===8?' So ngày đặt hàng trên UI với hai mốc đã ghi ở trên.':'');
  }
  find('walk-start').onclick=()=>perform(false);find('walk-second').onclick=()=>perform(true);find('walk-back').onclick=()=>select(selected-1);find('walk-next').onclick=()=>select(selected+1);
  find('walk-cql').onclick=async()=>{find('walk-cql-details').open=true;find('walk-cql-json').textContent='Đang đọc…';try{let response=await fetch('/api/cassandra?'+new URLSearchParams({solution:'A',table:steps[selected].table})),value=await response.json();if(!response.ok)throw Error(value.error);find('walk-cql-json').textContent=JSON.stringify(value,null,2);}catch(e){find('walk-cql-json').textContent=e.message;}};
  const originalRender=render;render=function(s){originalRender(s);update(s);};select(0);if(typeof state!=='undefined'&&state)update(state);
})();
