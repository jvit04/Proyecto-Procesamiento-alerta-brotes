'use strict';
const $=s=>document.querySelector(s), esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])), norm=s=>String(s).normalize('NFD').replace(/[\u0300-\u036f]/g,'').toUpperCase(), wk=r=>`${r.anio}-SE${String(r.se).padStart(2,'0')}`, score=r=>Number.isFinite(r?.score)?r.score.toFixed(3):'—';
const colors={BAJO:'#22C55E',MEDIO:'#EAB308',ALTO:'#D94B4B',SIN_DATOS:'#94A3B8',INSUFICIENTE:'#94A3B8'}, names={inicio:'Panel general',mapa:'Mapa y ranking',canal:'Canal endémico',ambiente:'Factores ambientales',modelos:'Modelos predictivos',sistema:'Sistema Big Data',reportes:'Reportes'};
let mapPin='todos',mapHover=null,rows=[],paths=[],hist={},metrics={},stamp='',page='inicio',ctx={dis:'dengue',week:'',prov:'',level:''},report={...ctx},sourceError=false;
const defaultCtx=()=>({dis:'dengue',week:latest(),prov:'',level:''});
const weeks=d=>[...new Set(rows.filter(r=>r.enfermedad===d).map(wk))].sort().reverse(), latest=()=>weeks('dengue')[0]||'', subset=c=>rows.filter(r=>r.enfermedad===c.dis&&wk(r)===c.week&&(!c.prov||norm(r.provincia)===norm(c.prov))&&(!c.level||r.nivel===c.level)), sorted=a=>a.slice().sort((a,b)=>(b.score??-1)-(a.score??-1));
function go(p,patch={}){mapPin='todos';mapHover=null;if(p==='alertas')p='reportes';if(!names[p])return;ctx={...ctx,...patch};if(p==='reportes')report={...ctx,kind:patch.kind||'alertas'};page=p;location.hash=p;$('#tip').hidden=true;if(innerWidth<=600)document.body.classList.add('collapsed');render();window.scrollTo(0,0)}
function opts(a,v){return a.map(([k,n])=>`<option value="${esc(k)}" ${k===v?'selected':''}>${esc(n)}</option>`).join('')}
function filters(c,province=true){return `<div class="filters"><label>Enfermedad<select id="dis">${opts([['dengue','Dengue'],['leptospirosis','Leptospirosis (experimental)']],c.dis)}</select></label><label>Semana<select id="week">${opts(weeks(c.dis).map(w=>[w,w]),c.week)}</select></label>${province?`<label>Provincia<select id="prov">${opts([['','Todas'],...paths.map(p=>[p.name,p.name])],c.prov)}</select></label>`:''}<button id="resetFilters" type="button">Limpiar filtros</button></div>`}
function bindFilters(c){for(const [id,key] of [['dis','dis'],['week','week'],['prov','prov'],['level','level']]){const el=$('#'+id);if(el)el.onchange=()=>{c[key]=el.value;if(key==='dis')c.week=weeks(c.dis)[0]||'';render()}}if($('#resetFilters'))$('#resetFilters').onclick=()=>{Object.assign(c,defaultCtx());render()}}
function table(a){return `<div class="scroll"><table><thead><tr><th>Provincia</th><th>Semana</th><th>Índice</th><th>Nivel</th></tr></thead><tbody>${sorted(a).map(r=>`<tr><td>${esc(r.provincia)}</td><td>${wk(r)}</td><td>${score(r)}</td><td>${esc(r.nivel)}</td></tr>`).join('')||'<tr><td colspan="4">Sin predicciones disponibles</td></tr>'}</tbody></table></div>`}
function mapPanel(a,c){return `<section class="panel map-panel"><div class="head"><h2>Riesgo territorial</h2><button class="link" id="mapReport">Generar reporte ↗</button></div><svg class="map" id="map" viewBox="0 0 560 372" aria-label="Mapa provincial de Ecuador"></svg><div class="legend">${['BAJO','MEDIO','ALTO','SIN_DATOS'].map(k=>`<span><i class="dot" style="background:${colors[k]}"></i>${k.replace('_',' ')}</span>`).join('')}</div>${page==='inicio'?'<div id="detail" class="province-detail"><p class="muted">Pasa el cursor sobre una provincia para consultar sus datos.</p></div>':''}</section>`}
function provinceDetail(p,r,c){
 const detail=$('#detail');if(!detail)return;
 const w=Number(c.week.slice(-2)),year=c.week.slice(0,4),name=norm(p);
 const h=hist.enfermedades?.[c.dis]?.[year]?.[name]?.find(x=>x[0]===w)||[];
 const fmt=(v,u='')=>Number.isFinite(v)?v.toLocaleString('es-EC',{maximumFractionDigits:2})+u:'Sin datos';
 const items=[['Índice de riesgo',validPrediction(r)?score(r):'Sin predicción'],['Humedad',fmt(h[5],' %')],['Temperatura media',fmt(h[4],' °C')],['Lluvia semanal',fmt(h[3],' mm')],['Incidencia / 100 mil hab.',fmt(h[1])],['Agua superficial (mes anterior)',fmt(h[6],' %')]];
 detail.innerHTML=`<div class="province-heading"><strong>${esc(p)}</strong><span>${esc(c.week)} · <b style="color:${validPrediction(r)?colors[r.nivel]:'#64748B'}">${esc(validPrediction(r)?r.nivel:'Sin predicción válida')}</b></span></div><div class="province-values">${items.map(([k,v])=>`<div><small>${esc(k)}</small><b>${esc(v)}</b></div>`).join('')}</div><small class="province-note">Observaciones históricas V3; agua: referencia mensual previa, no medición semanal.${c.dis==='leptospirosis'?' Modelo experimental.':''}</small>`;
}
function provinceCard(r,c){
 const w=Number(c.week.slice(-2)),year=c.week.slice(0,4),name=norm(r.provincia);
 const h=hist.enfermedades?.[c.dis]?.[year]?.[name]?.find(x=>x[0]===w)||[];
 const fmt=(v,u='')=>Number.isFinite(v)?v.toLocaleString('es-EC',{maximumFractionDigits:2})+u:'Sin datos';
 const items=[['Índice de riesgo',validPrediction(r)?score(r):'Sin predicción'],['Humedad',fmt(h[5],' %')],['Temperatura media',fmt(h[4],' °C')],['Lluvia semanal',fmt(h[3],' mm')],['Incidencia / 100 mil hab.',fmt(h[1])],['Agua superficial (mes anterior)',fmt(h[6],' %')]];
 const col=validPrediction(r)?colors[r.nivel]:colors.SIN_DATOS;
 return `<div class="province-card"><div class="pc-head"><div><strong>${esc(r.provincia)}</strong><small>${esc(c.week)} · ${displayDis(c.dis)}</small></div><span class="pc-level" style="background:${col}">${esc(validPrediction(r)?r.nivel:'Sin predicción')}</span></div><div class="pc-items">${items.map(([k,v])=>`<div class="pc-item"><small>${esc(k)}</small><b>${esc(v)}</b></div>`).join('')}</div><button class="link" id="clearProv" type="button">Ver todas las provincias ↗</button><small class="province-note">Observaciones históricas V3; agua: referencia mensual previa, no medición semanal.${c.dis==='leptospirosis'?' Modelo experimental.':''}</small></div>`;
}
function showLevelList(a,c,level){
 const detail=$('#detail');if(!detail)return;
 const titles={ALTO:'Provincias con riesgo alto',MEDIO:'Provincias con riesgo medio',BAJO:'Provincias con riesgo bajo',SIN_DATOS:'Provincias sin predicción válida',cobertura:'Provincias con predicción válida'};
 const lookup=new Map(a.map(r=>[norm(r.provincia),r]));
 let list;
 if(level==='cobertura')list=a.filter(validPrediction);
 else if(level==='SIN_DATOS')list=paths.filter(p=>!validPrediction(lookup.get(norm(p.name)))).map(p=>({provincia:p.name,score:null,nivel:'SIN_DATOS'}));
 else list=a.filter(r=>validPrediction(r)&&r.nivel===level);
 const ordered=level==='SIN_DATOS'?list.slice().sort((x,y)=>x.provincia.localeCompare(y.provincia)):sorted(list);
 const col=colors[level]||colors.SIN_DATOS;
 detail.innerHTML=`<div class="province-heading"><strong>${esc(titles[level]||level)}</strong><span><b style="color:${col}">${ordered.length} provincias</b></span></div><div class="level-list">${ordered.length?ordered.map(r=>`<div class="level-row"><span>${esc(r.provincia)}</span>${Number.isFinite(r.score)?`<div class="bar"><i style="width:${Math.max(4,100*r.score)}%;background:${colors[r.nivel]}"></i></div><b>${score(r)}</b>`:'<small class="muted">Sin predicción</small>'}</div>`).join(''):'<p class="muted">Sin provincias en este grupo.</p>'}</div><small class="province-note">Pulsa de nuevo la tarjeta o presiona Esc para quitar el enfoque.</small>`;
}
function positionTip(el,e,text){const t=$('#tip');t.textContent=text;t.hidden=false;const b=el.getBoundingClientRect(),x=Number.isFinite(e?.clientX)?e.clientX:b.left,y=Number.isFinite(e?.clientY)?e.clientY:b.top;t.style.left=Math.max(4,Math.min(x+12,innerWidth-t.offsetWidth-8))+'px';t.style.top=Math.max(4,Math.min(y+12,innerHeight-t.offsetHeight-8))+'px'}
function drawMap(a,c){
 const map=$('#map');if(!map)return;
 const lookup=new Map(a.map(r=>[norm(r.provincia),r]));
 let pinned=c.prov||'';
 const restore=()=>{
  const detail=$('#detail');if(!detail)return;
  const act=mapHover||mapPin;
  if(act!=='todos')return showLevelList(a,c,act);
  if(pinned)provinceDetail(pinned,lookup.get(norm(pinned)),c);
  else detail.innerHTML='<p class="muted">Pasa el cursor sobre una provincia para consultar sus datos.</p>';
 };
 const applyPinned=()=>{
  map.querySelectorAll('path').forEach(x=>{
   const sel=!!pinned&&norm(x.dataset.mapProvince)===norm(pinned);
   x.classList.toggle('is-selected',sel);
   x.classList.toggle('is-hovered',sel);
  });
  map.classList.toggle('map-isolating',!!pinned||map.classList.contains('has-focus'));
 };
 const clearHoverOnly=()=>{
  map.querySelectorAll('.is-hovered').forEach(x=>{if(!x.classList.contains('is-selected'))x.classList.remove('is-hovered')});
  if(!pinned&&!map.classList.contains('has-focus'))map.classList.remove('map-isolating');
 };
 const clearSelection=()=>{
  pinned='';
  map.querySelectorAll('.is-selected,.is-hovered').forEach(x=>{x.classList.remove('is-selected');x.classList.remove('is-hovered')});
  if(!map.classList.contains('has-focus'))map.classList.remove('map-isolating');
 };
 for(const p of paths){
  const r=lookup.get(norm(p.name)),el=document.createElementNS('http://www.w3.org/2000/svg','path');
  el.setAttribute('d',p.d);
  el.setAttribute('fill',validPrediction(r)?colors[r.nivel]:colors.SIN_DATOS);
  el.dataset.risk=validPrediction(r)?r.nivel:'SIN_DATOS';
  el.dataset.mapProvince=norm(p.name);
  el.setAttribute('tabindex','0');
  el.setAttribute('role','button');
  const text=`${p.name}\n${displayDis(c.dis)} · ${c.week}\n${validPrediction(r)?r.nivel:'Sin predicción válida'} · índice ${validPrediction(r)?score(r):'—'}`;
  el.setAttribute('aria-label',text);
  const enter=e=>{
   if(!map.classList.contains('has-focus')&&!pinned){
    map.querySelectorAll('.is-hovered').forEach(x=>x.classList.remove('is-hovered'));
    map.classList.add('map-isolating');
    el.classList.add('is-hovered');
    provinceDetail(p.name,r,c);
   }
   positionTip(el,e,text);
  };
  el.onpointerenter=enter;
  el.onpointermove=e=>positionTip(el,e,text);
  el.onfocus=enter;
  el.onblur=()=>{$('#tip').hidden=true};
  el.onclick=()=>{
   $('#tip').hidden=true;
   if(page==='inicio'){
    if(mapPin!=='todos'||mapHover){
     mapPin='todos';mapHover=null;
     map.classList.remove('has-focus');
     map.querySelectorAll('.is-highlighted,.is-dimmed').forEach(x=>{x.classList.remove('is-highlighted');x.classList.remove('is-dimmed')});
     document.querySelectorAll('[data-focus]').forEach(b=>{b.setAttribute('aria-pressed','false');b.classList.remove('preview')});
     const hint=$('#focusHint');if(hint)hint.textContent='Pasa el cursor para destacar · pulsa para fijar.';
    }
    if(pinned&&norm(pinned)===norm(p.name)){clearSelection();restore()}
    else{pinned=p.name;applyPinned();provinceDetail(p.name,r,c)}
   }else{ctx.prov=p.name;render()}
  };
  el.onkeydown=e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();el.onclick()}};
  map.append(el);
 }
 map.onpointerleave=()=>{$('#tip').hidden=true;clearHoverOnly();restore()};
 $('#mapReport').onclick=()=>go('reportes',{...c,prov:pinned||c.prov,kind:'alertas'});
 if(pinned)applyPinned();
 restore();
 if(page==='inicio')bindMapFocus(a,c,restore,clearSelection);
}
const riskLevels=['ALTO','MEDIO','BAJO'];
const validPrediction=r=>!!r&&Number.isFinite(r.score)&&riskLevels.includes(r.nivel);
function overview(a,c){
 const valid=a.filter(validPrediction), missing=Math.max(0,24-valid.length), pct=valid.length/24*100;
 const level=(k,n)=>`<button type="button" class="focus-control focus-level" data-focus="${k}" aria-pressed="false"><span class="risk-stripe" style="background:${colors[k]}"></span><span>${n}</span><strong>${valid.filter(r=>r.nivel===k).length}</strong></button>`;
 return `<section class="panel overview" aria-label="Resumen de vigilancia"><div class="overview-heading"><small>Vigilancia epidemiológica</small><h2>${displayDis(c.dis)}</h2><b class="period">${c.week?esc(c.week.slice(0,4))+' · Semana '+Number(c.week.slice(-2)):'Sin periodo disponible'}</b><small>Último periodo recibido · histórico</small></div><div class="overview-body"><button type="button" class="focus-control coverage-control" data-focus="cobertura" aria-pressed="false"><span>Cobertura provincial</span><span class="coverage-value"><strong>${valid.length}/24</strong><b>${pct.toLocaleString('es-EC',{maximumFractionDigits:1})}%</b></span><span class="coverage-track"><i style="width:${pct}%"></i></span></button><button type="button" class="focus-control missing-control" data-focus="SIN_DATOS" aria-pressed="false"><span class="dot" style="background:${colors.SIN_DATOS}"></span><span>${missing} sin predicción válida</span></button><div class="overview-levels">${level('ALTO','Riesgo alto')}${level('MEDIO','Riesgo medio')}${level('BAJO','Riesgo bajo')}</div></div><div class="overview-horizon"><strong>2–4 semanas</strong><small>Horizonte predictivo</small></div><small class="focus-hint" id="focusHint">Pasa el cursor para destacar · pulsa para fijar.</small></section>`;
}
function bindMapFocus(a,c,restoreFn,clearSelectionFn){
 const controls=[...document.querySelectorAll('[data-focus]')];
 const update=()=>{const active=mapHover||mapPin;const map=$('#map');map.classList.toggle('has-focus',active!=='todos');map.classList.toggle('map-isolating',active!=='todos');document.querySelectorAll('#map path').forEach(el=>{const match=active==='cobertura'?el.dataset.risk!=='SIN_DATOS':el.dataset.risk===active;el.classList.toggle('is-highlighted',active!=='todos'&&match);el.classList.toggle('is-dimmed',active!=='todos'&&!match)});controls.forEach(b=>{b.setAttribute('aria-pressed',String(mapPin===b.dataset.focus));b.classList.toggle('preview',active===b.dataset.focus)});$('#focusHint').textContent=mapPin==='todos'?'Pasa el cursor para destacar · pulsa para fijar.':'Enfoque fijado · pulsa de nuevo o presiona Esc para quitarlo.';if(restoreFn)restoreFn()};
 const activatePin=v=>{mapPin=v;mapHover=null;if(clearSelectionFn)clearSelectionFn();update()};
 controls.forEach(b=>{b.onpointerenter=e=>{if(e.pointerType!=='touch'){mapHover=b.dataset.focus;update()}};b.onpointerleave=()=>{mapHover=null;update()};b.onfocus=()=>{if(b.matches(':focus-visible')){mapHover=b.dataset.focus;update()}};b.onblur=()=>{mapHover=null;update()};b.onclick=()=>activatePin(mapPin===b.dataset.focus?'todos':b.dataset.focus);b.onkeydown=e=>{if(e.key==='Escape')activatePin('todos')}});
 $('#map').addEventListener('keydown',e=>{if(e.key==='Escape')activatePin('todos')});update();
}
function topRank(a){return `<section class="panel top-rank"><div class="head"><h2>Prioridad territorial · Top 5</h2><button class="link" id="fullRank">Explorar ↗</button></div><p class="muted">Provincias con mayor índice de riesgo</p><div class="rank-items">${sorted(a.filter(validPrediction)).slice(0,5).map(r=>`<div><button class="rank-link" data-province="${esc(r.provincia)}">${esc(r.provincia)} <b>${score(r)}</b></button><div class="bar"><i style="width:${100*r.score}%;background:${colors[r.nivel]}"></i></div></div>`).join('')||'<p class="muted">Sin predicciones disponibles.</p>'}</div></section>`}
const displayDis=d=>d==='leptospirosis'?'Leptospirosis':'Dengue';
const niceDate=x=>{const d=new Date(x);return x&&Number.isFinite(d.getTime())?d.toLocaleString('es-EC',{timeZone:'America/Guayaquil'}):'No disponible'};
function chart(data,labels,unit){
 const vals=data.flatMap(r=>r.slice(1,labels.length+1)).filter(Number.isFinite);
 if(!vals.length)return '<p class="muted">No hay observaciones registradas para este periodo.</p>';
 const max0=Math.max(1,...vals),step=10**Math.floor(Math.log10(max0/3)),max=Math.ceil(max0/step)*step;
 const end=Math.max(2,...data.map(r=>r[0])),x=w=>48+(w-1)/(end-1)*480,y=v=>166-v/max*140,cs=['#007A70','#64748B'];
 const marks=labels.map((l,i)=>{let prev=null,out='';for(const r of data){let v=r[i+1];if(!Number.isFinite(v)){prev=null;continue}if(prev&&r[0]===prev[0]+1)out+=`<line x1="${x(prev[0])}" y1="${y(prev[i+1])}" x2="${x(r[0])}" y2="${y(v)}" stroke="${cs[i]}" stroke-width="2" ${i?'stroke-dasharray="5 3"':''}/>`;out+=`<circle class="mark" cx="${x(r[0])}" cy="${y(v)}" r="4" fill="${cs[i]}" tabindex="0" data-chart-tip="${esc(l+' · SE '+r[0]+': '+v+' '+unit)}"/>`;prev=r}return out}).join('');
 const ticks=[...new Set([1,Math.ceil(end/2),end])];
 return `<svg class="chart" viewBox="0 0 548 194" role="img" aria-label="${esc(labels.join(' y '))}, ${esc(unit)}">${[0,.5,1].map(v=>`<line class="axis" x1="48" x2="528" y1="${y(v*max)}" y2="${y(v*max)}"/><text x="42" y="${y(v*max)+4}" text-anchor="end" font-size="11">${Number((v*max).toFixed(2))}</text>`).join('')}${marks}${ticks.map(w=>`<text x="${x(w)}" y="185" text-anchor="middle" font-size="11">SE ${w}</text>`).join('')}</svg><div class="legend">${labels.map((l,i)=>`<span><i class="dot" style="background:${cs[i]}"></i>${esc(l)} (${esc(unit)})</span>`).join('')}</div>`;
}
function historical(c){const year=c.week.slice(0,4),p=norm(c.prov||'GUAYAS'),end=Number(c.week.slice(-2));const data=hist.enfermedades?.[c.dis]?.[year]?.[p]||[];return {p,year,data:data.filter(r=>r[0]<=end)}}
function compactEnvironment(data){
 if(!data.some(r=>Number.isFinite(r[1])||Number.isFinite(r[3])))return '<p class="muted">No hay observaciones registradas para este periodo.</p>';
 const end=Math.max(2,...data.map(r=>r[0])),x=w=>58+(w-1)/(end-1)*460;
 const tracks=[{idx:1,label:'Incidencia / 100 mil hab.',color:'#0B293F',top:25,bottom:108},{idx:3,label:'Precipitación (mm)',color:'#007A70',top:145,bottom:228}];
 const content=tracks.map(t=>{const vs=data.map(r=>r[t.idx]).filter(Number.isFinite),m=Math.max(1,...vs),step=10**Math.floor(Math.log10(m/2)),max=Math.ceil(m/step)*step,y=v=>t.bottom-v/max*(t.bottom-t.top);let prev=null,marks='';for(const r of data){const v=r[t.idx];if(!Number.isFinite(v)){prev=null;continue}if(prev&&r[0]===prev[0]+1)marks+=`<line x1="${x(prev[0])}" y1="${y(prev[t.idx])}" x2="${x(r[0])}" y2="${y(v)}" stroke="${t.color}" stroke-width="2"/>`;marks+=`<circle cx="${x(r[0])}" cy="${y(v)}" r="4" fill="${t.color}" tabindex="0" data-chart-tip="${esc(t.label+' · SE '+r[0]+': '+v)}"/>`;prev=r}return `<text x="58" y="${t.top-9}" font-size="12" font-weight="600" style="fill:${t.color}">${t.label}</text>${[0,.5,1].map(v=>`<line class="axis" x1="58" x2="518" y1="${y(max*v)}" y2="${y(max*v)}"/><text x="51" y="${y(max*v)+4}" text-anchor="end" font-size="11">${Number((max*v).toFixed(2))}</text>`).join('')}${marks}${vs.length?'':`<text x="288" y="${(t.top+t.bottom)/2}" text-anchor="middle" font-size="12">Sin observaciones</text>`}`}).join('');
 return `<svg class="chart compact-env" viewBox="0 0 540 253" role="img" aria-label="Incidencia y precipitación, escalas independientes y semanas compartidas">${content}${[...new Set([1,Math.ceil(end/2),end])].map(w=>`<text x="${x(w)}" y="247" text-anchor="middle" font-size="11">SE ${w}</text>`).join('')}</svg>`;
}
function histPanel(c,type,actions=true){const h=historical(c),canal=type==='canal',title=canal?'Canal endémico':'Incidencia y precipitación';return `<section class="panel historical-panel"><div class="head"><h2>${title}</h2>${actions?`<button class="link" data-go="${canal?'canal':'ambiente'}">Explorar ↗</button>`:''}</div><p class="muted">${esc(h.p)} · ${esc(h.year)} · hasta ${esc(c.week||'sin semana')} · observaciones históricas V3</p>${!hist.enfermedades?'<p class="muted">Series V3 aún no exportadas. Ejecuta dashboard/exportar_series_v3.py.</p>':canal?chart(h.data.map(r=>r.slice(0,3)),['Incidencia observada','Límite del canal histórico'],'por 100 mil hab.')+'<p class="report-note">Canal de referencia 2020–2023 (excluye el propio año en entrenamiento), media + 2 desviaciones estándar; no corresponde al umbral del clasificador V3. Los huecos no equivalen a cero.</p>':page==='inicio'?compactEnvironment(h.data)+'<p class="report-note">Fuentes: incidencia y clima V3. Escalas independientes; asociación descriptiva, no causal.</p>':`<p class="chart-title">Incidencia semanal</p>${chart(h.data.map(r=>[r[0],r[1]]),['Incidencia'],'por 100 mil hab.')}<p class="chart-title">Precipitación semanal</p>${chart(h.data.map(r=>[r[0],r[3]]),['Precipitación'],'mm')}<p class="report-note">Fuentes: incidencia y clima V3. Se omiten acumulados de semanas climáticas incompletas. Asociación descriptiva, no causal.</p>`}</section>`}
function riskTrend(c){const ws=weeks(c.dis).filter(w=>w<=c.week).slice(0,10).reverse();const levels=['BAJO','MEDIO','ALTO','INSUFICIENTE'];const data=ws.map(w=>({w,counts:levels.map(k=>rows.filter(r=>r.enfermedad===c.dis&&wk(r)===w&&(r.nivel===k||(k==='INSUFICIENTE'&&!['BAJO','MEDIO','ALTO'].includes(r.nivel)))).length)}));const W=page==='mapa'?800:410;const max=Math.max(24,...data.map(d=>d.counts.reduce((a,b)=>a+b,0))),bw=Math.min(W===800?52:34,(W-70)/Math.max(1,ws.length)-7),x=i=>40+(i+.5)*(W-55)/Math.max(1,ws.length)-bw/2,y=v=>143-v/max*115;return `<section class="panel risk-trend"><div class="head"><h2>Evolución de riesgo</h2>${page==='inicio'?'<button class="link" data-go="mapa">Explorar ↗</button>':''}</div><p class="muted">${displayDis(c.dis)} · ámbito nacional · últimas ${ws.length} semanas recibidas</p>${!data.length?'<p>Sin predicciones.</p>':`<svg class="chart" viewBox="0 0 ${W} 172" role="img" aria-label="Número de predicciones por semana y nivel">${[0,12,24].map(v=>`<line class="axis" x1="32" x2="${W-8}" y1="${y(v)}" y2="${y(v)}"/><text x="27" y="${y(v)+4}" text-anchor="end" font-size="10">${v}</text>`).join('')}${data.map((d,i)=>{let sum=0;return d.counts.map((v,j)=>{const y0=y(sum+v);sum+=v;return `<rect x="${x(i)}" y="${y0}" width="${bw}" height="${v/max*115}" fill="${colors[levels[j]]}" ${v?'tabindex="0"':''} data-chart-tip="${esc(d.w+': '+levels[j]+' · '+v+' provincias')}"/>`}).join('')+`<text x="${x(i)+bw/2}" y="158" text-anchor="middle" font-size="10">${d.w.slice(-2)}</text>`}).join('')}<text x="32" y="170" font-size="10">Semana epidemiológica</text></svg><div class="legend">${levels.map(k=>`<span><i class="dot" style="background:${colors[k]}"></i>${k==='INSUFICIENTE'?'Sin información suficiente':k}</span>`).join('')}</div>`}</section>`}
function modelChart(d,m){return `<section class="panel model-chart"><h2>${displayDis(d)} · comparación en prueba · cobertura completa</h2><div class="legend"><span><i class="dot" style="background:#0B293F"></i>Random Forest</span><span><i class="dot" style="background:#009E91"></i>GBT</span></div>${[['auc','AUC'],['recall','Recall'],['prec','Precisión'],['f1','F1']].map(([k,n])=>`<div class="metric-group"><b>${n}</b><div class="metric-pair">${['RandomForest','GBT'].map((a,i)=>{const v=m.modelos?.[a]?.prueba_cobertura_completa?.[k];return Number.isFinite(v)?`<div class="metric-row" tabindex="0" data-chart-tip="${esc(a+' · '+n+': '+v.toFixed(3))}"><div class="metric-track"><i style="width:${v*100}%;background:${i?'#009E91':'#0B293F'}"></i></div><b>${v.toFixed(3)}</b></div>`:'<small>Sin métrica</small>'}).join('')}</div></div>`).join('')}<small>Escala 0–1 · prueba 2025–2026 · horizontes completos</small></section>`}
const flow=[['Entrada','Productores Python','Reproducen observaciones históricas de casos y clima por provincia y semana.'],['Transporte','Kafka · entrada','Recibe los eventos en topics casos-reportados y clima, y permite que el procesamiento los lea por lotes.'],['Procesamiento','Spark + modelos ML','Integra eventos con históricos de HDFS, calcula variables y aplica GBT para dengue y Random Forest para leptospirosis.'],['Salida','Kafka · alertas','Publica el índice de riesgo y su nivel, con enfermedad, provincia, semana y horizonte de 2–4 semanas.'],['Visualización','Consumidor + Visio','Consolida alertas por identificador, escribe JSON y permite consultar mapa, ranking y reportes.']];
function flowPanel(){return `<section class="panel"><h2>De los datos a la alerta</h2><p class="muted">Pasa el cursor, enfoca o selecciona una etapa para conocer su función.</p><div class="flow">${flow.map((f,i)=>`<button class="flow-node" data-stage="${i}" aria-pressed="${i===0}"><small>0${i+1} · ${f[0]}</small><strong>${f[1]}</strong></button>`).join('')}</div><div class="flow-detail" id="flowDetail" aria-live="polite"><b>${flow[0][1]}</b><p>${flow[0][2]}</p></div><p class="flow-storage"><b>HDFS ↔ Spark:</b> almacena los datos históricos, Parquet, modelos entrenados y checkpoints. Es una dependencia del procesamiento, no una etapa de transporte.</p></section><div class="layout equal-row system-row"><section class="panel"><h2>Actividad recibida</h2><p><b>${rows.length}</b> predicciones únicas en el JSON.</p><p>Última escritura: ${esc(niceDate(stamp))}</p><p class="muted">La recepción de datos no certifica el estado actual de Kafka, Spark o HDFS.</p></section><section class="panel"><h2>Modo de operación</h2><p>Reproducción histórica · académica</p><p>Horizonte de alerta: 2–4 semanas.</p></section></div>`}
function render(){if(!ctx.week||!weeks(ctx.dis).includes(ctx.week))ctx.week=weeks(ctx.dis)[0]||'';if(!report.week||!weeks(report.dis).includes(report.week))report.week=weeks(report.dis)[0]||'';$('#crumb').textContent=names[page];document.querySelectorAll('nav button').forEach(b=>b.classList.toggle('active',b.dataset.go===page));let c=page==='inicio'?{dis:'dengue',week:latest(),prov:'',level:''}:page==='reportes'?report:ctx;let a=subset(c),all=subset({...c,prov:'',level:''});let html=`<h1>${names[page]}</h1>${page==='inicio'?'<p class="intro">Sistema de vigilancia predictiva que identifica zonas con riesgo de brotes epidemiológicos en Ecuador a partir de información sanitaria y ambiental, con un horizonte de 2 a 4 semanas.</p><p class="muted academic-note">Demostración académica basada en datos históricos. No constituye una alerta sanitaria oficial.</p>':'<p class="muted">Reproducción histórica · horizonte de 2–4 semanas · uso académico, no clínico.</p>'}`;
if(c.dis==='leptospirosis'&&['mapa','canal','ambiente','reportes'].includes(page))html+='<p class="report-note"><b>Experimental:</b> el modelo no demuestra capacidad suficiente para priorizar intervenciones. Los niveles son ilustrativos; especificidad 0% en prueba completa.</p>';
if(page==='inicio'){html+=`<div class="overview-row equal-row">${overview(all,c)}${mapPanel(all,c)}</div><div class="equal-pair equal-row">${topRank(all)}${riskTrend(c)}</div><div class="equal-pair equal-row historical-row">${histPanel(c,'canal')}${histPanel(c,'ambiente')}</div>`}
else if(page==='mapa'){html+=filters(c)+`<div class="panel kpis"><div><b>${all.filter(validPrediction).length}/24</b>Cobertura provincial<small>${24-all.filter(validPrediction).length} sin predicción válida</small></div>${riskLevels.map(k=>`<div><b style="color:${k==='ALTO'?'#B83A3A':k==='MEDIO'?'#927000':'#15803d'}">${all.filter(r=>validPrediction(r)&&r.nivel===k).length}</b>Riesgo ${k.toLowerCase()}</div>`).join('')}<div><b>2–4</b>Semanas de anticipación</div></div><div class="layout equal-row surveillance-row">${mapPanel(all,c)}<section class="panel ranking-panel ${c.prov&&a.length===1?'single-province':''}"><h2>${c.prov&&a.length===1?'Detalle provincial':'Ranking provincial'}</h2><p class="muted rank-count">${a.length} ${a.length===1?'predicción':'predicciones'} · ${esc(c.prov||'Todas las provincias')}</p>${c.prov&&a.length===1?provinceCard(a[0],c):table(a)}</section></div><div class="wide-trend">${riskTrend(c)}</div>`}
else if(page==='canal'||page==='ambiente'){html+=filters(c)+histPanel(c,page,false)+'<button class="primary" id="contextReport">Preparar reporte</button>'}
else if(page==='modelos'){html+=`<div class="model-grid">${Object.entries(metrics).map(([d,m])=>modelChart(d,m)).join('')}</div><div class="model-grid">${Object.entries(metrics).map(([d,m])=>`<section class="panel"><h2>${displayDis(d)} · ${esc(m.ganador)}</h2><p>${m.experimental?'Experimental · ':''}Umbral ${m.umbral}</p><table><tr><th>Modelo</th><th>AUC prueba</th><th>Recall</th><th>F1</th></tr>${Object.entries(m.modelos).map(([n,v])=>`<tr><td>${esc(n)}</td><td>${v.prueba_cobertura_completa.auc.toFixed(3)}</td><td>${v.prueba_cobertura_completa.recall.toFixed(3)}</td><td>${v.prueba_cobertura_completa.f1.toFixed(3)}</td></tr>`).join('')}</table><p>Seleccionado por F1 en validación 2024 con cobertura completa.</p><p>F1 cobertura completa: ${m.modelos[m.ganador].prueba_cobertura_completa.f1.toFixed(3)}</p></section>`).join('')||'<p>Métricas V3 no disponibles.</p>'}</div><p>Índices no calibrados. Leptospirosis experimental: AUC 0,513 y especificidad 0% en prueba completa. No apto para priorizar intervenciones. Bandas de riesgo ilustrativas, no clínicas.</p>`}
else if(page==='sistema'){html+=flowPanel()}
else if(page==='reportes'){html+=filters(c)+`<div class="filters"><label>Nivel de riesgo<select id="level">${opts([['','Todos'],...['ALTO','MEDIO','BAJO','INSUFICIENTE'].map(k=>[k,k])],c.level)}</select></label><label>Contenido del reporte<select id="kind">${opts([['alertas','Predicciones y alertas'],['canal','Alertas + canal endémico'],['ambiente','Alertas + incidencia y lluvia']],c.kind||'alertas')}</select></label></div><div class="panel"><h2>Vista previa · ${displayDis(c.dis)} · ${esc(c.week)}</h2><p>${a.length} predicciones · ${esc(c.prov||'Todas las provincias')} · ${esc(c.level||'Todos los niveles')}</p>${table(a)}<p>Fuente: alertas Kafka V3. Reproducción histórica; índices no calibrados.</p>${c.kind&&c.kind!=='alertas'&&!c.prov?'<p class="report-note">El gráfico histórico muestra GUAYAS por defecto; seleccione una provincia para cambiarlo.</p>':''}<div class="report-actions"><button class="primary" id="csv">Exportar alertas CSV</button><button id="print">Imprimir / guardar PDF</button></div></div>${c.kind&&c.kind!=='alertas'?histPanel(c,c.kind,false):''}`}
mapHover=null;$('#tip').hidden=true;$('#view').innerHTML=html;bindFilters(c);drawMap(all,c);document.querySelectorAll('[data-chart-tip]').forEach(el=>{const show=e=>positionTip(el,e,el.dataset.chartTip);el.onpointerenter=el.onpointermove=el.onfocus=show;el.onpointerleave=el.onblur=()=>$('#tip').hidden=true;el.setAttribute('aria-label',el.dataset.chartTip)});if($('#fullRank'))$('#fullRank').onclick=()=>go('mapa',c);if($('#clearProv'))$('#clearProv').onclick=()=>{ctx.prov='';render()};if($('#contextReport'))$('#contextReport').onclick=()=>go('reportes',{...c,prov:c.prov||'GUAYAS',kind:page});if($('#kind'))$('#kind').onchange=e=>{report.kind=e.target.value;render()};document.querySelectorAll('[data-province]').forEach(b=>b.onclick=()=>go('mapa',{...c,prov:b.dataset.province}));document.querySelectorAll('[data-stage]').forEach(b=>{const show=()=>{const i=Number(b.dataset.stage);document.querySelectorAll('[data-stage]').forEach(el=>el.setAttribute('aria-pressed',String(el===b)));$('#flowDetail').innerHTML=`<b>${flow[i][1]}</b><p>${flow[i][2]}</p>`};b.onmouseenter=b.onfocus=b.onclick=show});if($('#print'))$('#print').onclick=()=>window.print();if($('#csv'))$('#csv').onclick=()=>{const keys=['enfermedad','anio','se','provincia','score','nivel','modelo','experimental','simulado','features_faltantes','features_version','version_modelo','schema_version','umbral'];const q=v=>'"'+String(v??'').replace(/"/g,'""')+'"';const blob=new Blob(['\ufeff'+[keys.join(','),...a.map(r=>keys.map(k=>q(r[k])).join(','))].join('\n')],{type:'text/csv;charset=utf-8'});const u=URL.createObjectURL(blob),el=document.createElement('a');el.href=u;el.download=`visio-${c.dis}-${c.week}.csv`;el.click();URL.revokeObjectURL(u)};}
document.addEventListener('click',e=>{const b=e.target.closest('[data-go]');if(b){const patch=page==='inicio'?{dis:'dengue',week:latest(),prov:'',level:''}:{};go(b.dataset.go,patch)}});$('#toggle').onclick=()=>document.body.classList.toggle('collapsed');$('#closeNav').onclick=()=>document.body.classList.add('collapsed');window.addEventListener('hashchange',()=>{const p=location.hash.slice(1);if(p==='alertas'){go('reportes');return}if(names[p]&&p!==page){page=p;render()}});
async function get(p){const r=await fetch(p,{cache:'no-store'});if(!r.ok)throw Error(p);return r.json()}
async function tick(){try{const d=await get('assets/alertas_live_v3.json');if(d.schema_version!==3||!Array.isArray(d.alertas))throw Error('schema');$('#status').textContent=`${d.alertas.length} alertas · reproducción histórica · ${new Date(d.generado).toLocaleTimeString('es-EC',{timeZone:'America/Guayaquil'})}`;if(stamp!==d.generado){const changed=JSON.stringify(rows)!==JSON.stringify(d.alertas);rows=d.alertas.filter(r=>r.schema_version===3&&r.features_version===3&&r.version_modelo===3);stamp=d.generado;if(!changed&&page!=='sistema')return;if(!['reportes','mapa','canal','ambiente','alertas'].includes(page)||!$('#week')?.value)render();else if(page!=='reportes')render()}}catch(e){$('#status').textContent='Sin actualización disponible · '+(rows.length?'últimos datos conservados':'sin datos')}}
(async()=>{const results=await Promise.allSettled([get('assets/provincias_svg.json'),get('assets/series_v3.json'),get('assets/metricas_v3.json')]);paths=results[0].value||[];hist=results[1].value||{};metrics=results[2].value||{};page=location.hash==='#alertas'?'reportes':names[location.hash.slice(1)]?location.hash.slice(1):'inicio';if(innerWidth<=600)document.body.classList.add('collapsed');await tick();render();setInterval(tick,3000)})();
