(function(){
  var $ = function(s){ return document.querySelector(s); };
  var bind = function(sel, ev, fn){ var el = document.querySelector(sel); if (el) el.addEventListener(ev, fn); };
  var PAGE = document.body.getAttribute('data-page') || '';
  var PALETTE = ['#58a6ff','#3fb950','#d29922','#f85149','#bc8cff','#39c5cf','#db61a2','#7ee787',
                 '#ff9bce','#56d4dd','#e3b341','#a5d6ff','#7c8cff','#f0883e','#2ea043','#ff7b72'];
  var monitors = [], monIndex = {}, colorByMon = {}, chart = null, editingId = null, es = null;
  var sparkData = {};  // последние 60 проверок на монитор (спарклайны)
  var chartHidden = {};
  try { chartHidden = JSON.parse(localStorage.getItem('sm_chart_hidden') || '{}') || {}; } catch(e){ chartHidden = {}; }
  function saveChartHidden(){ try { localStorage.setItem('sm_chart_hidden', JSON.stringify(chartHidden)); } catch(e){} }
  var incidents = [];  // эпизоды инцидентов текущего окна (/api/incidents)
  var chartHours = parseInt(localStorage.getItem('sm_chart_hours') || '24', 10);
  if ([24,168,720].indexOf(chartHours) < 0) chartHours = 24;
  // Окно инцидентов (персист паттерн, как sm_mon_search/sm_chart_hours)
  var incDays = parseInt(localStorage.getItem('sm_inc_days') || '30', 10);
  if ([7,30,90].indexOf(incDays) < 0) incDays = 30;
  var incShowAll = false;   // дефолт top-10; «Показать все» расширяет окно

  // ─── Клавиатура/aria модалок ───
  // Стек открытых модалок: Esc закрывает ВЕРХНЮЮ; Tab/Shift+Tab циклит внутри;
  // при открытии фокус внутрь; при закрытии — возврат на кнопку-триггер.
  // Существующие ID и поведение кнопок/оверлеев не изменены — только добавления.
  var modalStack = [];
  function modalFocusables(root){
    return Array.prototype.filter.call(
      root.querySelectorAll('button, [href], input, select, textarea, [tabindex]:not([tabindex="-1"])'),
      function(el){ return !el.disabled && el.offsetParent !== null; });
  }
  function openModalA11y(el){
    if (!el) return;
    for (var i = 0; i < modalStack.length; i++) if (modalStack[i].el === el) return; // уже в стеке
    modalStack.push({ el: el, trigger: document.activeElement });
    var f = modalFocusables(el);
    if (f.length) { f[0].focus(); }
    else { el.setAttribute('tabindex', '-1'); el.focus(); }
  }
  function closeModalA11y(el){
    for (var i = modalStack.length - 1; i >= 0; i--){
      if (modalStack[i].el === el){
        var t = modalStack[i].trigger;
        modalStack.splice(i, 1);
        if (t && t !== document.body && document.contains(t)) { try { t.focus(); } catch(e){} }
        return;
      }
    }
  }
  function closeKeyModal(){
    $('#keymodal').classList.remove('open');
    closeModalA11y($('#keymodal'));
  }
  document.addEventListener('keydown', function(e){
    if (!modalStack.length) return;
    var top = modalStack[modalStack.length - 1].el;
    if (!top.classList.contains('open')) return;   // защитно: закрыта другим путём
    if (e.key === 'Escape'){
      e.preventDefault();
      if (top.id === 'modal') closeModal();
      else if (top.id === 'detail-modal') closeDetail();
      else if (top.id === 'keymodal') closeKeyModal();
      return;
    }
    if (e.key === 'Tab'){
      var f = modalFocusables(top);
      if (!f.length){ e.preventDefault(); top.focus(); return; }
      var act = document.activeElement;
      if (e.shiftKey){
        if (act === f[0] || !top.contains(act)){ e.preventDefault(); f[f.length - 1].focus(); }
      } else {
        if (act === f[f.length - 1] || !top.contains(act)){ e.preventDefault(); f[0].focus(); }
      }
    }
  });

  function fmtTime(ts){ try { return new Date(ts).toLocaleTimeString('ru-RU',{hour:'2-digit',minute:'2-digit'}); } catch(e){ return ''; } }
  function fmtDateTime(ts){ try { return new Date(ts).toLocaleString('ru-RU',{day:'2-digit',month:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit'}); } catch(e){ return ''; } }
  function fmtDay(ts){ try { return new Date(ts).toLocaleDateString('ru-RU',{day:'2-digit',month:'2-digit'}); } catch(e){ return ''; } }
  function esc(s){ return String(s==null?'':s).replace(/[&<>"']/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];}); }

  async function api(path, opts){
    var r = await fetch(path, opts), j = null;
    try { j = await r.json(); } catch(e) {}
    if (!r.ok){ var er = new Error((j && j.detail) || ('HTTP ' + r.status)); er.status = r.status; throw er; }
    return j;
  }
  function toast(msg, type){
    var d = document.createElement('div');
    d.className = 'item ' + (type || ''); d.textContent = msg;
    $('#toast').appendChild(d); setTimeout(function(){ d.remove(); }, 4000);
  }

  function fmtBytes(n){
    if (n==null) return '—';
    if (n < 1024) return n+' Б';
    if (n < 1024*1024) return (n/1024).toFixed(1)+' КБ';
    if (n < 1024*1024*1024) return (n/1024/1024).toFixed(1)+' МБ';
    return (n/1024/1024/1024).toFixed(2)+' ГБ';
  }
  async function loadSummary(){
    if(!$('#summary'))return;
    try {
      var s = await api('/api/summary');
      // карточки статусов — ссылки в журнал с фильтром типа события
      var cards = [
        {label:'Всего', value:s.total, cls:''},
        {label:'Работают', value:s.up, cls:'up', href:'/journal?type=up'},
        {label:'Недоступны', value:s.down, cls:s.down>0?'down':'', href:'/journal?type=down'},
        {label:'Медленно', value:s.slow, cls:s.slow>0?'slow':'', href:'/journal?type=slow'},
        {label:'На паузе', value:s.paused, cls:''},
        {label:'Ср. отклик', value:(s.avgResponseTime!=null? s.avgResponseTime+' мс':'—'), cls:''},
        {label:'Uptime 24ч', value:(s.overallUptime!=null? s.overallUptime+'%':'—'), cls:''},
        {label:'Размер БД', value:fmtBytes(s.dbSizeBytes), cls:'', title:'Размер файла SQLite (sm_db_size_bytes в /metrics)'}
      ];
      $('#summary').innerHTML = cards.map(function(c){
        var attrs = (c.title?' title="'+esc(c.title)+'"':'');
        var inner = '<div class="label">'+c.label+'</div>'
             + '<div class="value '+c.cls+'">'+esc(c.value)+'</div>';
        return c.href ? '<a class="stat stat-link" href="'+c.href+'"'+attrs+'>'+inner+'</a>'
                      : '<div class="stat"'+attrs+'>'+inner+'</div>';
      }).join('');
    } catch(e) {}
  }

  function statusBadge(st){
    if (st==='up') return '<span class="badge up"><span class="d"></span>Up</span>';
    if (st==='slow') return '<span class="badge slow"><span class="d"></span>Slow</span>';
    if (st==='down') return '<span class="badge down"><span class="d"></span>Down</span>';
    if (st==='paused') return '<span class="badge paused"><span class="d"></span>Пауза</span>';
    return '<span class="badge unknown"><span class="d"></span>Нет данных</span>';
  }

  async function fetchMonitors(){
    monitors = await api('/api/monitors');
    monIndex = {}; monitors.forEach(function(m){ monIndex[m.id]=m; });
    monitors.forEach(function(m,i){ if(!colorByMon[m.id]) colorByMon[m.id]=PALETTE[i%PALETTE.length]; });
  }
  async function loadMonitors(){
    await fetchMonitors();
    var cnt = $('#mon-count'); if (cnt) cnt.textContent = monitors.length ? monitors.length+' шт.' : '';
    var emp = $('#empty'); if (emp) emp.style.display = monitors.length ? 'none' : 'block';
    renderMonitors();
    renderCerts();
    renderChartChips();
    populateHmSelect();
    populateTagFilter();
    loadHeatmaps();
    // deep-link /monitors?monitor=<id> — открыть карточку монитора
    if (!_monDeepLinkDone){
      _monDeepLinkDone = true;
      var _dlm = new URLSearchParams(location.search).get('monitor');
      if (_dlm && monIndex[_dlm]){ try { openDetail(_dlm); } catch(e){} }
    }
  }
  var _monDeepLinkDone = false;

  var monSearch = '', monStatusFilter = 'all', monTagFilter = '';
  try { monSearch = localStorage.getItem('sm_mon_search') || ''; monStatusFilter = localStorage.getItem('sm_mon_status') || 'all'; monTagFilter = localStorage.getItem('sm_mon_tag') || ''; } catch(e){}
  function allTags(){
    var set = {};
    monitors.forEach(function(m){
      (m.tags||'').split(',').forEach(function(t){ t=t.trim(); if(t) set[t]=1; });
    });
    return Object.keys(set).sort();
  }
  function populateTagFilter(){
    var sel = $('#mon-tag-filter'); if (!sel) return;
    var prev = monTagFilter || sel.value || '';
    var tags = allTags();
    sel.innerHTML = '<option value="">Все теги</option>' + tags.map(function(t){
      return '<option value="'+esc(t)+'">'+esc(t)+'</option>';
    }).join('');
    monTagFilter = tags.indexOf(prev) >= 0 ? prev : '';
    sel.value = monTagFilter;
  }
  function visibleMonitors(){
    var q = monSearch.toLowerCase();
    return monitors.filter(function(m){
      if (q && (m.name||'').toLowerCase().indexOf(q)<0 && (m.url||'').toLowerCase().indexOf(q)<0
          && (m.tags||'').toLowerCase().indexOf(q)<0 && (m.notes||'').toLowerCase().indexOf(q)<0) return false;
      if (monTagFilter){
        var mt = (m.tags||'').split(',').map(function(x){return x.trim();});
        if (mt.indexOf(monTagFilter) < 0) return false;
      }
      if (monStatusFilter==='paused') return !!m.paused;
      if (monStatusFilter!=='all'){
        if (m.paused) return false;
        if ((m.lastStatus||'none')!==monStatusFilter) return false;
      }
      return true;
    });
  }
  // секция «Сертификаты» — TLS-мониторы, отсортированные по дням
  // до истечения (Источник — certDaysLeft из /api/monitors). Пусто ->
  // секция скрыта целиком. Бейджи: <=14 warn, 15-30 caution, >30 ok.
  function renderCerts(){
    var sec = $('#cert-section'); if (!sec) return;
    var list = $('#cert-list'); if (!list) return;
    var rows = monitors.filter(function(m){ return m.certDaysLeft != null; })
      .sort(function(a,b){ return a.certDaysLeft - b.certDaysLeft; });
    if (!rows.length){ sec.style.display = 'none'; return; }
    sec.style.display = '';
    list.innerHTML = rows.map(function(m){
      var d = m.certDaysLeft;
      var cls = d <= 14 ? 'cert-b-warn' : (d <= 30 ? 'cert-b-caution' : 'cert-b-ok');
      var lbl = d <= 14 ? 'warn' : (d <= 30 ? 'caution' : 'ok');
      return '<div class="event-row"><span class="ev-name">'+esc(m.name)+'</span>'
        + '<span class="muted small">SSL-сертификат</span>'
        + '<span class="spacer" style="flex:1"></span>'
        + '<span class="cert-b '+cls+'" title="Дней до истечения сертификата">'+lbl+' · '+d+' дн.</span></div>';
    }).join('');
  }
  // сортировка списка мониторов (select #mon-sort, localStorage)
  var monSort = 'name';
  try { monSort = localStorage.getItem('sm_mon_sort') || 'name'; } catch(e){}
  var STATUS_RANK = {down:0, slow:1, up:2, paused:3, unknown:4, none:4};
  function cmpNumDesc(key){
    return function(a,b){
      var x=a[key], y=b[key];
      if (x==null && y==null) return 0;
      if (x==null) return 1;
      if (y==null) return -1;
      return (y-x) || (a.name||'').localeCompare(b.name||'');
    };
  }
  function sortMonitors(list){
    var l = list.slice();
    if (monSort==='status') l.sort(function(a,b){
      var ra=STATUS_RANK[a.paused?'paused':(a.lastStatus||'none')];
      var rb=STATUS_RANK[b.paused?'paused':(b.lastStatus||'none')];
      return (ra-rb) || (a.name||'').localeCompare(b.name||'');
    });
    else if (monSort==='health') l.sort(cmpNumDesc('healthScore'));
    else if (monSort==='latency') l.sort(cmpNumDesc('responseTime'));
    else if (monSort==='p95') l.sort(cmpNumDesc('p95Ms'));
    else if (monSort==='lastcheck') l.sort(function(a,b){
      return String(b.lastCheck||'').localeCompare(String(a.lastCheck||''));
    });
    else l.sort(function(a,b){ return (a.name||'').localeCompare(b.name||''); });
    return l;
  }
  function renderMonitors(){
    if(!$('#monitors'))return;
    var list = sortMonitors(visibleMonitors());
    $('#mon-count').textContent = monitors.length ? (list.length!==monitors.length? list.length+' из '+monitors.length+' шт.' : monitors.length+' шт.') : '';
    $('#monitors').innerHTML = list.map(function(m){
      var rt = m.responseTime!=null ? m.responseTime+' мс' : '—';
      var cert = (m.certDaysLeft!=null && m.certDaysLeft<=14) ? '<span class="cert-warn">SSL '+m.certDaysLeft+' дн.</span>' : '';
      var badgeSt = m.paused ? 'paused' : (m.lastStatus||'none');
      var tagsHtml = m.tags ? '<div class="tags">'+m.tags.split(',').filter(Boolean).map(function(t){return '<span class="tag">'+esc(t)+'</span>';}).join('')+'</div>' : '';
      var lock = m.httpUser ? ' <span title="HTTP Basic-доступ">&#128274;</span>' : '';
      var noteTip = m.notes ? ' <span class="muted small" title="'+esc(m.notes)+'" style="cursor:help">&#128221;</span>' : '';
      var p95 = m.p95Ms ? '<span title="p95 отклика за 7 дней">p95: <b>'+esc(m.p95Ms)+' мс</b></span>' : '';
      // p95 >= 80% таймаута монитора — предупреждение (граница: условие >=
      // включительно)
      var p95warn = (m.p95Ms != null && m.timeout > 0 && m.p95Ms >= 0.8 * m.timeout)
        ? '<span class="cert-warn" title="p95 за 7 дней ('+esc(m.p95Ms)+' мс) >= 80% таймаута монитора ('+esc(m.timeout)+' мс) — вероятны таймауты проверок">&#9888; p95 близко к timeout</span>'
        : '';
      var isHb = m.checkType === 'heartbeat';
      var urlLine = isHb
        ? '<div class="url muted">внешний пинг (dead man\'s switch) · интервал '+esc(m.interval)+'с</div>'
        : '<div class="url">'+esc(m.url)+'</div>';
      var wh = '';
      if (m.webhookLastStatus === 'ok') wh = ' <span class="wh-ok" title="Вебхук: последняя доставка успешна'+(m.webhookLastAt? ' · '+fmtDateTime(m.webhookLastAt):'')+'">&#10003; вебхук</span>';
      else if (m.webhookLastStatus === 'fail') wh = ' <span class="wh-fail" title="Вебхук: 3 неудачные попытки — dead-letter'+(m.webhookLastAt? ' · '+fmtDateTime(m.webhookLastAt):'')+'">&#9888; вебхук: dead-letter</span>';
      var hbBtn = (isHb && m.heartbeatKeySet) ? '<button class="btn sm" data-act="hbkey" data-id="'+m.id+'" title="Показать ключ пинг-эндпоинта (фиксируется в журнале)">&#128273; Ключ</button>' : '';
      // чип зависимости — «родитель down» подсвечивает подавление алертов
      var depChip = '';
      if (m.dependsOn){
        var par = monIndex[m.dependsOn];
        var parName = par ? par.name : m.dependsOn;
        var supp = !!(par && par.lastStatus === 'down');
        depChip = '<span class="dep-chip'+(supp?' supp':'')+'" data-depchip="'+m.id+'"'
          + ' title="'+(supp ? 'Родитель «'+esc(parName)+'» недоступен — алерты подавлены'
                            : 'Зависит от: '+esc(parName))+'">&#128279; '+esc(parName)
          + (supp ? ' (подавлено)' : '')+'</span>';
      }
      // маркер скрытого монитора (не виден на публичной /status)
      var hiddenChip = (m.publicShow === false)
        ? '<span class="hidden-chip" title="Скрыт с публичной страницы /status, RSS и бейджей">&#128065; скрыт</span>'
        : '';
      var hsCls = m.healthScore==null ? '' : (m.healthScore>=80 ? ' hs-ok' : m.healthScore>=50 ? ' hs-mid' : ' hs-bad');
      var hsTxt = m.healthScore==null ? '—' : String(m.healthScore);
      var hs = '<span class="health-score'+hsCls+'" data-score="'+(m.healthScore==null?'-':m.healthScore)+'" title="Health score (0–100): uptime 30д + инциденты 30д + латентность p95/timeout">Health: '+esc(hsTxt)+'</span>';
      // тренд health-score за 7 дней (по дням) — мини-спарклайн
      var hsSpark = '';
      var tr = m.scoreTrend;
      if (tr && tr.length){
        var sttl = 'Тренд score (7 дней, по дням): ' + tr.map(function(v){ return v==null?'—':v; }).join(' \u2192 ');
        var spts = [];
        for (var sdi=0; sdi<tr.length; sdi++){ if (tr[sdi]!=null) spts.push([sdi, tr[sdi]]); }
        if (spts.length >= 2){
          var spW=56, spH=14;
          var spPts = spts.map(function(p){
            var x = (p[0]/(tr.length-1))*(spW-2)+1;
            var y = spH-1-(p[1]/100)*(spH-2);
            return x.toFixed(1)+','+y.toFixed(1);
          }).join(' ');
          hsSpark = '<svg class="score-spark" width="'+spW+'" height="'+spH+'" viewBox="0 0 '+spW+' '+spH+'" role="img"><title>'+esc(sttl)+'</title><polyline fill="none" stroke="currentColor" stroke-width="1.5" points="'+spPts+'"/></svg>';
        } else {
          hsSpark = '<span class="score-spark muted small" title="'+esc(sttl)+'">\u2192 —</span>';
        }
      }
      return '<div class="mon'+(m.paused?' paused':'')+'" data-id="'+m.id+'">'
        + '<div class="top"><input type="checkbox" class="msel" data-id="'+m.id+'" title="Выбрать для массовых операций">'
        + '<div style="flex:1"><div class="name">'+esc(m.name)+' '+cert+lock+noteTip+wh+depChip+hiddenChip+'</div>'
        + urlLine+tagsHtml+'</div><span data-badge>'+statusBadge(badgeSt)+'</span></div>'
        + '<div class="meta">'+hs+hsSpark+'<span>Отклик: <b>'+esc(rt)+'</b></span>'
        + '<span>Интервал: <b>'+esc(m.interval)+'с</b></span>'
        + (m.slowMs? '<span>Slow-порог: <b>'+esc(m.slowMs)+' мс</b></span>':'')
        + (m.failThreshold>1? '<span>Порог падений: <b>'+esc(m.failThreshold)+'</b></span>':'')
        + p95 + p95warn
        + '<span title="Uptime 24ч: '+esc(fmtPct(m.uptime24h))+' · 7д: '+esc(fmtPct(m.uptime7d))+' · 30д: '+esc(fmtPct(m.uptime30d))+'">Uptime 24ч: <b>'+esc(fmtPct(m.uptime24h))+'</b></span>'
        + (m.method && m.method!=='GET'? '<span>'+esc(m.method)+'</span>':'')
        + (m.escBaseMin||m.escCapMin? '<span title="Пер-мониторная эскалация">эскал: '+esc(m.escBaseMin||'—')+'/'+esc(m.escCapMin||'—')+' мин</span>':'')
        + (m.telegramEnabled?'<span>&#128276; TG</span>':'')+'</div>'
        + '<div class="strip" data-strip="'+m.id+'"></div>'
        + '<div class="strip-legend"><span>24ч назад</span><span>сейчас</span></div>'
        + '<div class="spark" data-spark="'+m.id+'"></div>'
        + '<div class="hm-mini" data-hmcard="'+m.id+'" title="Доступность за 90 дней"></div>'
        + '<div class="hm-mini-legend"><span>90 дней</span><span>сегодня</span></div>'
        + '<div class="actions">'
        + '<button class="btn sm" data-act="detail" data-id="'+m.id+'" title="График отклика за 24ч, uptime и heatmap 90 дней">Подробнее</button>'
        + '<button class="btn sm" data-act="ping" data-id="'+m.id+'">Проверить</button>'
        + '<button class="btn sm" data-act="pause" data-id="'+m.id+'">'+(m.paused?'&#9654; Запустить':'&#9208; Пауза')+'</button>'
        + '<button class="btn sm" data-act="dup" data-id="'+m.id+'" title="Создать копию настроек (на паузе). Пароль basic-auth и прокси не переносятся — задайте заново">&#10697; Копия</button>'
        + hbBtn
        + '<button class="btn sm" data-act="edit" data-id="'+m.id+'">Изменить</button>'
        + '<button class="btn sm danger" data-act="del" data-id="'+m.id+'">Удалить</button>'
        + '</div></div>';
    }).join('');
    list.forEach(function(m){ loadStrip(m.id); renderSpark(m.id); });
    updateBulkBar();
  }

  // ─── спарклайны последних 60 проверок ────────────────────────────
  async function loadSparklines(){
    if(!$('#monitors'))return;
    try {
      var d = await api('/api/sparklines?points=60');
      sparkData = d.data || {};
    } catch(e) { sparkData = {}; }
    visibleMonitors().forEach(function(m){ renderSpark(m.id); });
  }
  function sparkSvg(mid){
    var pts = sparkData[mid] || [];
    if (pts.length < 60)
      return '<div class="spark-empty" title="Спарклайн рисуется после 60 проверок">спарклайн: данных '+pts.length+'/60</div>';
    var color = colorByMon[mid] || '#58a6ff';
    var W = 100, H = 16, pad = 1.5;
    var max = 1;
    pts.forEach(function(p){ if ((p.rt||0) > max) max = p.rt||0; });
    var poly = [], dots = '';
    pts.forEach(function(p, i){
      var x = (i/(pts.length-1))*W;
      var y = H - pad - Math.min(1, (p.rt||0)/max)*(H-2*pad);
      poly.push(x.toFixed(1)+','+y.toFixed(1));
      if (p.s !== 'up' && p.s !== 'slow')
        dots += '<circle cx="'+x.toFixed(1)+'" cy="'+y.toFixed(1)+'" r="1.4" fill="#f85149"><title>'+fmtDateTime(p.ts)+' · '+esc(p.s||'')+'</title></circle>';
    });
    return '<svg class="spark-svg" viewBox="0 0 '+W+' '+H+'" preserveAspectRatio="none" role="img" aria-label="спарклайн отклика">'
         + '<polyline points="'+poly.join(' ')+'" fill="none" stroke="'+color+'" stroke-width="1" vector-effect="non-scaling-stroke"/>'
         + dots + '</svg>';
  }
  function renderSpark(mid){
    var el = document.querySelector('[data-spark="'+mid+'"]');
    if (el) el.innerHTML = sparkSvg(mid);
  }

  async function loadStrip(mid){
    try {
      var strip = await api('/api/availability/'+encodeURIComponent(mid));
      var el = document.querySelector('[data-strip="'+mid+'"]');
      if (!el) return;
      el.innerHTML = strip.map(function(s){
        return '<div class="seg '+s.state+'" title="'+fmtDateTime(s.t)+' &middot; '+s.state+'"></div>';
      }).join('');
    } catch(e) {}
  }

  // ── маркеры инцидентов на графике отклика ──────────────────────
  // Источник — /api/incidents (существующий); own Chart.js plugin,
  // без внешних зависимостей. Полосы: fill rgba(248,81,73,0.35) + краевые
  // линии #f85149 (сплошные, 2px). Идущий эпизод (endedAt=null) — до правого
  // края окна (#12b). Скрытый датасет (chartHidden) — маркер не рисуется (#12d).
  function fmtDurMs(ms){
    if (ms == null) return '—';
    var s = Math.round(ms / 1000);
    if (s < 60) return s + 'с';
    var m = Math.floor(s / 60); s = s % 60;
    if (m < 60) return m + 'м' + (s ? ' ' + s + 'с' : '');
    var h = Math.floor(m / 60); m = m % 60;
    if (h < 24) return h + 'ч' + (m ? ' ' + m + 'м' : '');
    var d = Math.floor(h / 24); h = h % 24;
    return d + 'д' + (h ? ' ' + h + 'ч' : '');
  }
  var incidentBandsPlugin = {
    id: 'incidentBands',
    afterDraw: function(ch){
      if (!incidents.length) return;
      var xs = ch.scales && ch.scales.x, area = ch.chartArea;
      if (!xs || !area) return;
      var ctx = ch.ctx;
      ctx.save();
      incidents.forEach(function(inc){
        if (chartHidden[inc.monitorId]) return;                                   // #12d
        var x1 = xs.getPixelForValue(inc.startedAt);
        var x2 = inc.endedAt != null ? xs.getPixelForValue(inc.endedAt) : xs.right; // #12b
        if (x2 < area.left || x1 > area.right) return;                            // вне окна (#12c)
        x1 = Math.max(x1, area.left); x2 = Math.min(x2, area.right);
        ctx.fillStyle = 'rgba(248,81,73,0.35)';
        ctx.fillRect(x1, area.top, Math.max(1, x2 - x1), area.bottom - area.top);
        ctx.strokeStyle = '#f85149'; ctx.lineWidth = 2;
        ctx.beginPath();
        ctx.moveTo(x1, area.top); ctx.lineTo(x1, area.bottom);
        if (inc.endedAt != null){ ctx.moveTo(x2, area.top); ctx.lineTo(x2, area.bottom); }
        ctx.stroke();
      });
      ctx.restore();
    }
  };
  // #12f: hover по полосе — DOM-тултип (positioned div, не canvas-tooltip)
  function bindChartTip(){
    var cv = $('#rt-chart'); if (!cv) return;
    var box = cv.parentNode;
    if (box && getComputedStyle(box).position === 'static') box.style.position = 'relative';
    var tip = document.createElement('div');
    tip.id = 'chart-ep-tip';
    tip.style.cssText = 'position:absolute;display:none;z-index:50;background:#1c2129;border:1px solid rgba(248,81,73,0.4);border-radius:6px;padding:6px 9px;font-size:12px;color:#c9d1d9;pointer-events:none;max-width:280px;line-height:1.5';
    if (box) box.appendChild(tip);
    cv.addEventListener('mousemove', function(e){
      if (!chart || !incidents.length){ tip.style.display = 'none'; return; }
      var rect = cv.getBoundingClientRect();
      var mx = e.clientX - rect.left, my = e.clientY - rect.top;
      var area = chart.chartArea, xs = chart.scales.x;
      if (!area || !xs || mx < area.left || mx > area.right || my < area.top || my > area.bottom){
        tip.style.display = 'none'; return;
      }
      for (var i = 0; i < incidents.length; i++){
        var inc = incidents[i];
        if (chartHidden[inc.monitorId]) continue;
        var x1 = xs.getPixelForValue(inc.startedAt);
        var x2 = inc.endedAt != null ? xs.getPixelForValue(inc.endedAt) : xs.right;
        if (mx >= x1 - 2 && mx <= x2 + 2){
          tip.innerHTML = '<b>' + esc(inc.name) + '</b><br>начало: ' + fmtDateTime(inc.startedAt)
            + '<br>' + (inc.endedAt != null ? 'конец: ' + fmtDateTime(inc.endedAt) : 'статус: идёт')
            + '<br>длительность: ' + fmtDurMs(inc.durationMs)
            + '<br>down-чеков: ' + (inc.checks || 0);
          tip.style.display = 'block';
          tip.style.left = Math.min(mx + 14, rect.width - 190) + 'px';
          tip.style.top = Math.min(my + 14, rect.height - 24) + 'px';
          return;
        }
      }
      tip.style.display = 'none';
    });
    cv.addEventListener('mouseleave', function(){ tip.style.display = 'none'; });
  }
  function initChart(){
    if(!$('#rt-chart'))return;
    if (window.Chart){ Chart.defaults.color = '#8b949e'; Chart.defaults.borderColor = '#21262d'; }
    chart = new Chart(document.getElementById('rt-chart'), {
      type:'line',
      plugins:[incidentBandsPlugin],   // полосы инцидентов
      data:{datasets:[]},
      options:{
        responsive:true, maintainAspectRatio:false, animation:{duration:250},
        interaction:{mode:'nearest', intersect:false},
        plugins:{
          legend:{display:false},
          tooltip:{callbacks:{
            title:function(items){ return items.length? fmtDateTime(items[0].parsed.x):''; },
            label:function(item){ return ' '+item.dataset.label+': '+(item.parsed.y!=null? item.parsed.y+' мс':'недоступен'); }}
          }
        },
        scales:{
          x:{type:'linear', ticks:{color:'#8b949e', maxTicksLimit:8, callback:function(v){return chartHours>48? fmtDay(v):fmtTime(v);}}, grid:{color:'#21262d'}},
          y:{beginAtZero:true, ticks:{color:'#8b949e', callback:function(v){return v+' мс';}}, grid:{color:'#21262d'}}
        }
      }
    });
    updateChartRange();
  }
  function updateChartRange(){
    if(!chart)return;
    if(!chart) return;
    var now = Date.now();
    chart.options.scales.x.min = now - chartHours*3600*1000;
    chart.options.scales.x.max = now;
  }
  async function loadChart(){
    if(!chart)return;
    if (!chart) return;
    try {
      // эпизоды окна грузятся вместе с timeseries (days = chartHours/24)
      var incApiDays = Math.max(1, Math.round(chartHours / 24));
      var res = await Promise.all([
        api('/api/timeseries?hours=' + chartHours),
        api('/api/incidents?days=' + incApiDays).catch(function(){ return []; })
      ]);
      var ts = res[0];
      incidents = res[1] || [];
      var byMon = {};
      ts.forEach(function(p){ (byMon[p.monitorId]=byMon[p.monitorId]||[]).push(p); });
      chart.data.datasets = monitors.map(function(m){
        var c = colorByMon[m.id] || '#58a6ff';
        return { label:m.name, _mid:m.id, data:(byMon[m.id]||[]).map(function(p){return {x:p.ts,y:p.responseTime};}),
                 borderColor:c, backgroundColor:c+'33', spanGaps:true, tension:.3, pointRadius:2,
                 hidden:!!chartHidden[m.id] };
      });
      updateChartRange();
      chart.update();
    } catch(e) {}
  }

  function renderChartChips(){
    if(!$('#chart-filters'))return;
    var bar = document.getElementById('chart-filters');
    if (!bar) return;
    if (!monitors.length){ bar.innerHTML = ''; return; }
    bar.innerHTML = monitors.map(function(m){
      var off = !!chartHidden[m.id];
      var c = colorByMon[m.id] || '#58a6ff';
      return '<button type="button" class="chip'+(off?' off':'')+'" data-mid="'+esc(m.id)+'">'
           + '<span class="cdot" style="background:'+(off?'#484f58':c)+'"></span>'+esc(m.name)+'</button>';
    }).join('')
    + '<span class="spacer"></span>'
    + '<button type="button" class="btn ghost sm" id="chip-all">Все</button>'
    + '<button type="button" class="btn ghost sm" id="chip-none">Ничего</button>';
  }
  function applyChartVisibility(){
    if(!chart)return;
    if (!chart) return;
    chart.data.datasets.forEach(function(ds){ ds.hidden = !!chartHidden[ds._mid]; });
    chart.update();
    renderChartChips();
  }
  var cfEl = document.getElementById('chart-filters');
  if (cfEl) cfEl.addEventListener('click', function(e){
    var chip = e.target.closest('.chip');
    if (chip){
      var mid = chip.getAttribute('data-mid');
      if (chartHidden[mid]) delete chartHidden[mid]; else chartHidden[mid] = 1;
      saveChartHidden(); applyChartVisibility();
      return;
    }
    if (e.target.id === 'chip-all'){ chartHidden = {}; saveChartHidden(); applyChartVisibility(); }
    else if (e.target.id === 'chip-none'){
      chartHidden = {};
      monitors.forEach(function(m){ chartHidden[m.id] = 1; });
      saveChartHidden(); applyChartVisibility();
    }
  });
  var cpEl = document.getElementById('chart-period');
  if (cpEl) cpEl.addEventListener('click', function(e){
    var b = e.target.closest('button'); if (!b) return;
    var h = parseInt(b.getAttribute('data-h'), 10);
    if ([24,168,720].indexOf(h) < 0 || h === chartHours) return;
    chartHours = h;
    try { localStorage.setItem('sm_chart_hours', String(h)); } catch(err){}
    this.querySelectorAll('button').forEach(function(x){ x.classList.toggle('active', x===b); });
    updateChartRange(); loadChart();
  });
  // restore the active period chip from localStorage
  (function(){
    var bar = document.getElementById('chart-period');
    if (bar) bar.querySelectorAll('button').forEach(function(x){
      x.classList.toggle('active', parseInt(x.getAttribute('data-h'),10) === chartHours);
    });
  })();

  async function loadHistory(){
    if(!$('#hist-table'))return;
    try {
      var rows = await api('/api/history?limit=30');
      var tb = $('#hist-table tbody');
      if (!rows.length){ tb.innerHTML='<tr><td colspan="5" class="muted" style="text-align:center;padding:22px">Пока нет записей</td></tr>'; return; }
      tb.innerHTML = rows.map(function(r){
        var pill = r.status==='up' ? '<span class="pill up">up</span>'
                 : r.status==='slow' ? '<span class="pill slow">slow</span>'
                 : '<span class="pill down">down</span>';
        var rt = r.responseTime!=null? r.responseTime+' мс':'—';
        return '<tr><td class="muted">'+fmtDateTime(r.timestamp)+'</td><td>'+esc(r.monitorName||'')+'</td>'
          +'<td>'+pill+'</td><td>'+esc(rt)+'</td><td class="muted small">'+esc(r.error||'')+'</td></tr>';
      }).join('');
    } catch(e) {}
  }

  // ─── 90-day heatmap + incidents ──────────────────────────────────────
  var hmMid = '';
  function populateHmSelect(){
    if(!$('#hm-mon'))return;
    var sel = $('#hm-mon'); if (!sel) return;
    var prev = hmMid || sel.value;
    if (!monitors.length){ sel.innerHTML = '<option value="">—</option>'; hmMid = ''; return; }
    sel.innerHTML = monitors.map(function(m){
      return '<option value="'+esc(m.id)+'">'+esc(m.name)+'</option>';
    }).join('');
    var exists = monitors.some(function(m){ return m.id === prev; });
    hmMid = exists ? prev : monitors[0].id;
    sel.value = hmMid;
  }
  function hmClass(d){
    if (d.pct == null) return 'l0';
    if (d.pct >= 100) return 'l4';
    if (d.pct >= 99) return 'l3';
    if (d.pct >= 90) return 'l2';
    return 'l1';
  }
  async function loadHistoryAnalytics(){
    if(!$('#heatmap'))return;
    if (!hmMid && monitors.length) hmMid = monitors[0].id;
    if (!hmMid) {
      var hb = $('#heatmap'); if (hb) hb.innerHTML = '';
      var ib0 = $('#incidents-list'); if (ib0) ib0.innerHTML = '<p class="muted small">Нет мониторов.</p>';
      return;
    }
    try {
      var hm = await api('/api/heatmap/'+encodeURIComponent(hmMid)+'?days=90');
      var box = $('#heatmap');
      if (box) box.innerHTML = hm.map(function(d){
        var t = d.date+': '+(d.pct!=null? d.pct+'%':'нет данных')+' · '+d.checks+' проверок'+(d.down?', '+d.down+' down':'');
        return '<div class="hm-cell '+hmClass(d)+'" title="'+esc(t)+'"></div>';
      }).join('');
      var badDays = hm.filter(function(d){ return d.down > 0; }).length;
      var totalChecks = hm.reduce(function(a,d){ return a + d.checks; }, 0);
      var st = $('#hm-stats');
      if (st) st.textContent = (badDays ? badDays+' дн. с ошибками · ' : '') + totalChecks+' проверок за 90 дн.';
    } catch(e) {}
    await renderIncidents();
  }

  // ─── Окно хранения (retentionDays) из /api/prefs; 0 = unlimited ───
  var _retDays = null;
  async function getRetDays(){
    if (_retDays !== null) return _retDays;
    try { var p = await api('/api/prefs'); _retDays = parseInt(p.retentionDays, 10) || 0; }
    catch(e){ _retDays = 0; }
    return _retDays;
  }

  // ─── Лента эпизодов выбранного монитора ───
  // Окно из #inc-days (персист sm_inc_days); дефолт top-10, «Показать все (N)»
  // раскрывает всё окно; lastError — в строке + полный текст в title.
  async function renderIncidents(){
    var ib = $('#incidents-list');
    if (!ib) return;
    var lbl = $('#inc-days-label'); if (lbl) lbl.textContent = String(incDays);
    // Подсказка, когда окно больше хранения (0 = unlimited — подсказки нет)
    var rd = await getRetDays();
    var rh = $('#inc-ret-hint');
    if (rh){
      if (rd > 0 && incDays > rd){ rh.textContent = 'хранится '+rd+' дней — более старые эпизоды удалены.'; rh.style.display = ''; }
      else rh.style.display = 'none';
    }
    if (!hmMid){ ib.innerHTML = '<p class="muted small">Нет мониторов.</p>'; return; }
    try {
      var inc = await api('/api/incidents?monitorId='+encodeURIComponent(hmMid)+'&days='+incDays);
      if (!inc.length){ ib.innerHTML = '<p class="muted small">Инцидентов за '+incDays+' дней нет.</p>'; return; }
      var closed = inc.filter(function(i){ return i.endedAt; });
      var mttr = null;
      if (closed.length){
        var sumMs = closed.reduce(function(a,i){ return a + (i.durationMs||0); }, 0);
        mttr = Math.round(sumMs / closed.length / 60000);
      }
      var shown = incShowAll ? inc : inc.slice(0, 10);
      ib.innerHTML = '<div class="inc-stats muted small">Инцидентов: '+inc.length
        + (closed.length ? ' · закрыто: '+closed.length : '')
        + (mttr != null ? ' · средний MTTR: '+mttr+' мин' : '') + '</div>'
        + shown.map(function(i){
            var dur = i.endedAt ? Math.max(1, Math.round((i.durationMs||0)/60000))+' мин' : 'идёт';
            return '<div class="inc-row">'
              + '<span class="pill '+(i.endedAt?'slow':'down')+'">'+(i.endedAt?'закрыт':'открыт')+'</span>'
              + '<span>'+fmtDateTime(i.startedAt)+(i.endedAt ? ' → '+fmtDateTime(i.endedAt) : '')+'</span>'
              + '<span class="muted small">'+dur+' · '+i.checks+' проверок</span>'
              + '<span class="muted small inc-err" title="'+esc(i.lastError||'')+'">'+esc((i.lastError||'').slice(0,80))+'</span></div>';
          }).join('')
        + ((!incShowAll && inc.length > 10)
            ? '<button class="btn ghost sm" id="inc-more" type="button">Показать все ('+inc.length+')</button>'
            : '');
      var mb = $('#inc-more');
      if (mb) mb.addEventListener('click', function(){ incShowAll = true; renderIncidents(); });
    } catch(e) {}
  }

  function openModal(m){
    editingId = m ? m.id : null;
    $('#modal-title').textContent = m ? 'Изменить монитор' : 'Добавить монитор';
    $('#m-name').value = m? m.name : '';
    $('#m-url').value = m? m.url : '';
    $('#m-interval').value = m? m.interval : 60;
    $('#m-timeout').value = m? (m.timeout||10000) : 10000;
    $('#m-slow').value = m? (m.slowMs||0) : 0;
    $('#m-failthr').value = m? (m.failThreshold||1) : 1;
    $('#m-expect').value = m? (m.expectStatus||0) : 0;
    $('#m-method').value = m? (m.method||'GET') : 'GET';
    $('#m-keyword').value = m? (m.expectKeyword||'') : '';
    $('#m-headers').value = m? (m.headers||'') : '';
    $('#m-tg').checked = m? !!m.telegramEnabled : true;
    $('#m-tgchat').value = m? (m.tgChatId||'') : '';
    $('#m-tgthread').value = m? (m.tgThreadId||'') : '';
    $('#m-ctype').value = m? (m.checkType||'http') : 'http';
    $('#m-slo').value = m? String(m.sloTarget||99) : '99';
    $('#m-etype').value = m? (m.expectType||'keyword') : 'keyword';
    $('#m-maint').value = m? String(m.maintenanceUntil||'').replace('Z','').slice(0,16) : '';
    $('#m-tags').value = m? (m.tags||'') : '';
    $('#m-dnsrtype').value = m? (m.dnsRecordType||'A') : 'A';
    $('#m-dnsexpect').value = m? (m.dnsExpect||'') : '';
    $('#m-httpuser').value = m? (m.httpUser||'') : '';
    var hp = $('#m-httppass');
    hp.value = '';
    hp.placeholder = (m && m.httpPassSet) ? 'пароль задан — пусто оставить без изменений' : '';
    $('#m-codes').value = m? (m.expectCodes||'') : '';
    $('#m-maintrule').value = m? (m.maintRule||'') : '';
    $('#m-notes').value = m? (m.notes||'') : '';
    $('#m-escbase').value = m? (m.escBaseMin||0) : 0;
    $('#m-esccap').value = m? (m.escCapMin||0) : 0;
    var hbgEl = $('#m-hbgrace');  // grace heartbeat (heartbeat-мониторы)
    if (hbgEl) hbgEl.value = m? (m.hbGrace||0) : 0;
    // зависимость (себя исключить — цикл запрещён бэкендом)
    var depSel = $('#m-depends');
    if (depSel){
      var dopts = '<option value="">— нет —</option>';
      monitors.forEach(function(x){
        if (m && x.id === m.id) return;
        dopts += '<option value="'+x.id+'">'+esc(x.name)+'</option>';
      });
      depSel.innerHTML = dopts;
      depSel.value = (m && monIndex[m.dependsOn]) ? m.dependsOn : '';
    }
    // видимость на публичной странице (по умолчанию — виден)
    var psEl = $('#m-publicshow');
    if (psEl) psEl.checked = m ? (m.publicShow !== false) : true;
    // прокси монитора — значение секрета не отдаётся, только флаг
    var tgp = $('#m-tgproxy');
    tgp.value = '';
    tgp.placeholder = (m && m.tgProxySet)
      ? 'прокси задан — пусто оставить без изменений'
      : 'например: socks5://127.0.0.1:1080';
    syncDnsRow();
    $('#m-err').textContent='';
    $('#modal').classList.add('open');
    openModalA11y($('#modal'));
  }
  function closeModal(){ $('#modal').classList.remove('open'); closeModalA11y($('#modal')); }
  function syncDnsRow(){
    var ct = $('#m-ctype').value;
    $('#m-dnsrow').style.display = ct==='dns' ? '' : 'none';
    // heartbeat — URL не нужен, пинг приходит снаружи
    $('#m-urllabel').textContent = ct==='heartbeat'
      ? 'URL не нужен — пинг приходит извне (ключ выдаётся при сохранении)'
      : 'URL (HTTP) / tcp://host:port / dns://domain';
    $('#m-url').placeholder = ct==='heartbeat' ? '—' : 'https://example.com';
  }
  bind('#m-ctype','change', syncDnsRow);

  async function testMonitorForm(){
    var body = { name:$('#m-name').value.trim(), url:$('#m-url').value.trim(),
                 interval:parseInt($('#m-interval').value,10)||60,
                 timeout:parseInt($('#m-timeout').value,10)||10000,
                 slowMs:parseInt($('#m-slow').value,10)||0,
                 failThreshold:parseInt($('#m-failthr').value,10)||1,
                 expectStatus:parseInt($('#m-expect').value,10)||0,
                 method:$('#m-method').value||'GET',
                 expectKeyword:$('#m-keyword').value.trim(),
                 headers:$('#m-headers').value.trim(),
                 telegramEnabled:$('#m-tg').checked,
                 tgChatId:$('#m-tgchat').value.trim(),
                 tgThreadId:$('#m-tgthread').value.trim(),
                 checkType:$('#m-ctype').value,
                 expectType:$('#m-etype').value,
                 maintenanceUntil:$('#m-maint').value,
                 sloTarget:parseFloat($('#m-slo').value)||99,
                 tags:$('#m-tags').value.trim(),
                 dnsRecordType:$('#m-dnsrtype').value,
                 dnsExpect:$('#m-dnsexpect').value.trim(),
                 httpUser:$('#m-httpuser').value.trim(),
                 httpPass:$('#m-httppass').value,
                 expectCodes:$('#m-codes').value.trim(),
                 maintRule:$('#m-maintrule').value.trim(),
                 notes:$('#m-notes').value.trim(),
                 escBaseMin:parseInt($('#m-escbase').value,10)||0,
                 escCapMin:parseInt($('#m-esccap').value,10)||0,
                 hbGrace:parseInt(($('#m-hbgrace')||{value:0}).value,10)||0,
                 dependsOn:($('#m-depends')||{}).value||'',
                 tgProxy:($('#m-tgproxy')||{}).value||'',
                 id:editingId||'' };
    if (!body.url && body.checkType!=='heartbeat'){ $('#m-err').textContent='Заполните URL'; return; }
    var btn = $('#modal-test'); btn.disabled = true;
    try {
      var r = await api('/api/monitors/test', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
      var txt = 'Проверка: '+r.status+(r.responseTime!=null? ' · '+r.responseTime+' мс':'')+(r.error? ' · '+r.error:'');
      toast(txt, r.status==='up'?'ok':'err');
      $('#m-err').textContent = '';
    } catch(e){ $('#m-err').textContent = e.message; }
    finally { btn.disabled = false; }
  }
  bind('#modal-test','click', testMonitorForm);
  async function saveMonitor(){
    var body = { name:$('#m-name').value.trim(), url:$('#m-url').value.trim(),
                 interval:parseInt($('#m-interval').value,10)||60,
                 timeout:parseInt($('#m-timeout').value,10)||10000,
                 slowMs:parseInt($('#m-slow').value,10)||0,
                 failThreshold:parseInt($('#m-failthr').value,10)||1,
                 expectStatus:parseInt($('#m-expect').value,10)||0,
                 method:$('#m-method').value||'GET',
                 expectKeyword:$('#m-keyword').value.trim(),
                 headers:$('#m-headers').value.trim(),
                 telegramEnabled:$('#m-tg').checked,
                 tgChatId:$('#m-tgchat').value.trim(),
                 tgThreadId:$('#m-tgthread').value.trim(),
                 checkType:$('#m-ctype').value,
                 expectType:$('#m-etype').value,
                 maintenanceUntil:$('#m-maint').value,
                 sloTarget:parseFloat($('#m-slo').value)||99,
                 tags:$('#m-tags').value.trim(),
                 dnsRecordType:$('#m-dnsrtype').value,
                 dnsExpect:$('#m-dnsexpect').value.trim(),
                 httpUser:$('#m-httpuser').value.trim(),
                 httpPass:$('#m-httppass').value,
                 expectCodes:$('#m-codes').value.trim(),
                 maintRule:$('#m-maintrule').value.trim(),
                 notes:$('#m-notes').value.trim(),
                 escBaseMin:parseInt($('#m-escbase').value,10)||0,
                 escCapMin:parseInt($('#m-esccap').value,10)||0,
                 hbGrace:parseInt(($('#m-hbgrace')||{value:0}).value,10)||0,
                 dependsOn:($('#m-depends')||{}).value||'',
                 // видимость на публичной странице /status
                 publicShow: ($('#m-publicshow')||{checked:true}).checked,
                 tgProxy:($('#m-tgproxy')||{}).value||'' };
    if (!body.name || (!body.url && body.checkType!=='heartbeat')){ $('#m-err').textContent='Заполните название и URL'; return; }
    try {
      var res;
      if (editingId) res = await api('/api/monitors/'+encodeURIComponent(editingId), {method:'PUT',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
      else res = await api('/api/monitors', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
      closeModal(); toast(editingId?'Монитор обновлён':'Монитор добавлен','ok');
      if (res && res.heartbeatKey) showKeyModal('Ключ heartbeat создан', res.heartbeatKey, res.pingPath, true);
      await refreshAll();
    } catch(e){ $('#m-err').textContent = e.message; }
  }
  async function deleteMonitor(id){
    var m = monIndex[id];
    if (!confirm('Удалить монитор «'+(m?m.name:id)+'»?')) return;
    try { await api('/api/monitors/'+encodeURIComponent(id), {method:'DELETE'}); toast('Монитор удалён','ok'); await refreshAll(); }
    catch(e){ toast('Ошибка: '+e.message,'err'); }
  }
  async function pingMonitor(id){
    try {
      var r = await api('/api/monitors/'+encodeURIComponent(id)+'/ping', {method:'POST'});
      toast('Проверка: '+r.status+(r.responseTime!=null? ' · '+r.responseTime+' мс':''), r.status==='up'?'ok':'err');
    } catch(e){ toast('Ошибка: '+e.message,'err'); }
  }
  async function duplicateMonitor(id){
    try {
      var r = await api('/api/monitors/'+encodeURIComponent(id)+'/duplicate', {method:'POST'});
      toast('Копия создана (на паузе). Пароль basic-auth и прокси не перенесены — задайте заново при необходимости','ok');
      if (r && r.heartbeatKey) showKeyModal('Ключ heartbeat копии', r.heartbeatKey, r.pingPath, true);
      await refreshAll();
    } catch(e){ toast('Ошибка: '+e.message,'err'); }
  }
  // ─── показ ключа heartbeat (один раз / по запросу сессии) ────────
  function showKeyModal(title, key, pingPath, once){
    $('#keymodal-title').textContent = title;
    $('#keymodal-note').textContent = once
      ? 'Ключ показывается только сейчас — сохраните его. Повторный просмотр возможен кнопкой «Ключ» на карточке (фиксируется в журнале).'
      : 'Ключ пинг-эндпоинта. Просмотр зафиксирован в журнале событий.';
    $('#keymodal-key').value = key;
    $('#keymodal-path').value = location.origin + pingPath;
    $('#keymodal-err').textContent = '';
    $('#keymodal').classList.add('open');
    openModalA11y($('#keymodal'));
  }
  async function showHbKey(id){
    try {
      var r = await api('/api/monitors/'+encodeURIComponent(id)+'/heartbeat-key/reveal', {method:'POST'});
      showKeyModal('Ключ heartbeat: '+((monIndex[id]||{}).name||id), r.heartbeatKey, r.pingPath, false);
    } catch(e){ toast('Ошибка: '+e.message,'err'); }
  }
  bind('#keymodal-x','click', closeKeyModal);
  bind('#keymodal-close','click', closeKeyModal);
  bind('#keymodal','click', function(e){ if(e.target===this) closeKeyModal(); });
  bind('#keymodal-copy','click', function(){
    var v = $('#keymodal-path').value;
    if (navigator.clipboard && navigator.clipboard.writeText){
      navigator.clipboard.writeText(v).then(function(){ toast('Пинг скопирован','ok'); },
        function(){ $('#keymodal-err').textContent='Не удалось скопировать — выделите вручную'; });
    } else { $('#keymodal-path').select(); $('#keymodal-err').textContent='Выделите и скопируйте вручную'; }
  });
  async function togglePause(id){
    var m = monIndex[id]; if (!m) return;
    try {
      await api('/api/monitors/'+encodeURIComponent(id), {method:'PUT',headers:{'Content-Type':'application/json'},body:JSON.stringify({paused:!m.paused})});
      toast(m.paused?'Монитор запущен':'Монитор на паузе','ok');
      await refreshAll();
    } catch(e){ toast('Ошибка: '+e.message,'err'); }
  }

  // ─── модалка монитора — график отклика 24ч, uptime, heatmap 90д ───
  var detailChart = null;
  async function openDetail(id, noPush){
    var m = monIndex[id]; if (!m) return;
    $('#detail-title').textContent = m.name;
    $('#detail-modal').classList.add('open');
    openModalA11y($('#detail-modal'));
    if (!noPush){ try { history.pushState({monitor:id},'',location.pathname+'?monitor='+encodeURIComponent(id)); } catch(e){} }
    var statsEl = $('#detail-stats');
    statsEl.innerHTML = '<span class="muted small">Загрузка…</span>';
    var hmEl = $('#detail-hm'); hmEl.innerHTML = '';
    var ts24 = [], hm = [];
    try { ts24 = await api('/api/timeseries?monitorId='+encodeURIComponent(id)+'&hours=24'); } catch(e){}
    try { hm = await api('/api/heatmap/'+encodeURIComponent(id)+'?days=90'); } catch(e){}
    // uptime — ИЗ ЕДИНОГО ИСТОЧНИКА: поля uptime24h/7d/30d объекта монитора
    // (те же значения db.uptime, что карточка и SLO). Клиентский расчёт 24ч из
    // сырых чеков удалён — он был «вторым расчётом», расходившимся с SLO.
    var up24 = m.uptime24h != null ? m.uptime24h : null;
    var slo7 = m.uptime7d != null ? m.uptime7d : null;
    var slo30 = m.uptime30d != null ? m.uptime30d : null;
    statsEl.innerHTML =
        '<span>Статус: '+statusBadge(m.paused?'paused':(m.lastStatus||'none'))+'</span>'
      + '<span>Uptime 24ч: <b>'+(up24!=null? up24+'%' : '—')+'</b></span>'
      + '<span>Uptime 7д: <b>'+(slo7!=null? slo7+'%' : '—')+'</b></span>'
      + '<span>Uptime 30д: <b>'+(slo30!=null? slo30+'%' : '—')+'</b></span>'
      + '<span>Проверок за 24ч: <b>'+ts24.length+'</b></span>';
    // график 24ч (down-точки — разрывы линии)
    if (detailChart){ try{ detailChart.destroy(); }catch(e){} detailChart = null; }
    if (ts24.length){
      $('#detail-chart').parentElement.style.display = '';
      $('#detail-chart-empty').style.display = 'none';
      if (window.Chart){
        detailChart = new Chart(document.getElementById('detail-chart'), {
          type:'line',
          data:{datasets:[{
            label:m.name,
            data:ts24.map(function(x){ return {x:x.ts, y:(x.status==='down'? null : x.responseTime)}; }),
            borderColor:'#58a6ff', backgroundColor:'#58a6ff33',
            pointRadius:2, spanGaps:false, tension:.25
          }]},
          options:{
            responsive:true, maintainAspectRatio:false, animation:{duration:250},
            interaction:{mode:'nearest', intersect:false},
            plugins:{
              legend:{display:false},
              tooltip:{callbacks:{
                title:function(items){ return items.length? fmtDateTime(items[0].parsed.x):''; },
                label:function(item){ return ' '+(item.parsed.y!=null? item.parsed.y+' мс':'недоступен'); }
              }}
            },
            scales:{
              x:{type:'linear',ticks:{color:'#8b949e',maxTicksLimit:8,callback:function(v){return fmtTime(v);}},grid:{color:'#21262d'}},
              y:{beginAtZero:true,ticks:{color:'#8b949e',callback:function(v){return v+' мс';}},grid:{color:'#21262d'}}
            }
          }
        });
      }
    } else {
      $('#detail-chart').parentElement.style.display = 'none';
      $('#detail-chart-empty').style.display = '';
    }
    // heatmap 90 дней
    if (hm.length){
      hmEl.innerHTML = hm.map(function(d){
        var t = d.date+': '+(d.pct!=null? d.pct+'%':'нет данных')+' · '+d.checks+' проверок'+(d.down?', '+d.down+' down':'');
        return '<div class="hm-cell '+hmClass(d)+'" title="'+esc(t)+'"></div>';
      }).join('');
    } else {
      hmEl.innerHTML = '<div class="detail-empty">Нет данных за 90 дней.</div>';
    }
  }
  function closeDetail(){
    $('#detail-modal').classList.remove('open');
    closeModalA11y($('#detail-modal'));
    if (location.search.indexOf('monitor=') >= 0){ try { history.replaceState({},'',location.pathname); } catch(e){} }
    if (detailChart){ try{ detailChart.destroy(); }catch(e){} detailChart = null; }
  }
  bind('#detail-x','click', closeDetail);
  bind('#detail-close','click', closeDetail);
  bind('#detail-modal','click', function(e){ if(e.target===this) closeDetail(); });

  // ─── мини-heatmap на карточках (один запрос на все мониторы) ───
  async function loadHeatmaps(){
    if(!document.querySelector('.mon'))return;
    var data = null;
    try { var r = await api('/api/heatmaps?days=90'); data = r.data; } catch(e){ return; }
    if (!data) return;
    Object.keys(data).forEach(function(mid){
      var box = document.querySelector('[data-hmcard="'+mid+'"]');
      if (!box) return;
      var hm = data[mid] || [];
      box.innerHTML = hm.map(function(d){
        var t = d.date+': '+(d.pct!=null? d.pct+'%':'нет данных');
        return '<div class="hm-cell '+hmClass(d)+'" title="'+esc(t)+'"></div>';
      }).join('');
    });
  }

  // ─── чип зависимости — подсветка подавления при смене статуса родителя ───
  function refreshDepChips(parentId){
    if(!document.querySelector('.mon'))return;
    var par = monIndex[parentId]; if (!par) return;
    var supp = par.lastStatus === 'down';
    monitors.forEach(function(ch){
      if (ch.dependsOn !== parentId) return;
      var el = document.querySelector('[data-depchip="'+ch.id+'"]');
      if (!el) return;
      el.className = 'dep-chip'+(supp?' supp':'');
      el.title = supp ? 'Родитель «'+par.name+'» недоступен — алерты подавлены'
                      : 'Зависит от: '+par.name;
      el.innerHTML = '&#128279; '+esc(par.name)+(supp?' (подавлено)':'');
    });
  }

  var EVENT_ICON = {down:'&#128308;', up:'&#128994;', slow:'&#128993;', cert:'&#128220;', config:'&#9881;', auth:'&#128273;', escalation:'&#128257;', crud:'&#128221;', webhook:'&#128225;', heartbeat:'&#128147;', email:'&#9993;', alert:'&#9888;'};
  var eventsTimer = null;
  function scheduleEvents(){
    if (eventsTimer) return;
    eventsTimer = setTimeout(function(){ eventsTimer=null; loadEvents(); }, 3000);
  }
  var lastEvents = [];
  // Относительное время <24ч (граница:
  // 23ч59м — относительное, 24ч01м — абсолютное); абсолютное — в title строки
  function fmtAgo(ts){
    var d = Date.now() - ts; if (d < 0) d = 0;
    if (d < 60000) return 'только что';
    if (d < 3600000) return Math.floor(d/60000) + ' мин назад';
    if (d < 86400000) return Math.floor(d/3600000) + ' ч назад';
    return fmtDateTime(ts);
  }
  // параметры журнала из URL (единый источник правды после syncEvUrl)
  function evUrlParams(){
    try { return new URLSearchParams(location.search); } catch(e){ return new URLSearchParams(); }
  }
  function evApiParams(){
    var p = evUrlParams(), parts = [];
    var q = p.get('q'); if (q) parts.push('q='+encodeURIComponent(q));
    var f = p.get('from'); if (f) parts.push('from='+encodeURIComponent(f));
    var t = p.get('to');
    if (t){ // UI-удобство: голая дата «по» = включая этот день (API-контракт не меняем)
      if (t.length === 10) t += 'T23:59:59';
      parts.push('to='+encodeURIComponent(t));
    }
    return parts.length ? ('&'+parts.join('&')) : '';
  }
  // Фильтр дат журнала — подсказка, когда дата раньше окна хранения
  async function evRetHint(){
    var h = $('#ev-ret-hint'); if (!h) return;
    var rd = await getRetDays();
    if (!rd){ h.style.display = 'none'; return; }
    var cutD = new Date(Date.now() - rd * 86400000).toISOString().slice(0, 10);
    var f = $('#events-from'), t = $('#events-to');
    var fv = f && f.value ? f.value : '';
    var tv = t && t.value ? t.value : '';
    if ((fv && fv < cutD) || (tv && tv < cutD)){
      h.textContent = 'хранится '+rd+' дней — события за этот период удалены.';
      h.style.display = '';
    } else h.style.display = 'none';
  }
  function syncEvUrl(){
    try {
      var p = evUrlParams();
      var qEl = $('#events-q'), fEl = $('#events-from'), tEl = $('#events-to');
      var qv = qEl ? qEl.value.trim() : '';
      if (qv) p.set('q', qv); else p.delete('q');
      if (fEl && fEl.value) p.set('from', fEl.value); else p.delete('from');
      if (tEl && tEl.value) p.set('to', tEl.value); else p.delete('to');
      var s = p.toString();
      history.replaceState({},'',location.pathname+(s?'?'+s:''));
    } catch(e){}
  }
  // Единый форматер процента uptime (null -> «—»; значения из db.uptime)
  function fmtPct(v){ return (v===null||v===undefined) ? '—' : v+'%'; }
  function renderEvents(){
    if(!$('#events-list'))return;
    var box = $('#events-list');
    var fe = $('#events-filter'); var f = fe ? fe.value : '';
    var up = evUrlParams();
    var hasSrv = !!(up.get('q') || up.get('from') || up.get('to'));
    var evts = f ? lastEvents.filter(function(e){ return e.type === f; }) : lastEvents;
    if (!evts.length){
      box.innerHTML = hasSrv || f
        ? '<p class="muted small" style="padding:10px 16px">Ничего не найдено по фильтрам.</p>'
        : '<p class="muted small" style="padding:10px 16px">Событий пока нет.</p>';
      return;
    }
    box.innerHTML = evts.map(function(e){
      var mid = e.monitorId;
      var isSys = (mid === null || mid === undefined || mid === 0 || mid === '0');
      var name = isSys ? 'система' : (monIndex[mid] ? monIndex[mid].name : mid);
      return '<div class="event-row" data-ts="'+e.ts+'"><span class="ev-ic">'+(EVENT_ICON[e.type]||'&#8505;')+'</span>'
        + '<span class="ev-name">'+esc(name)+'</span>'
        + '<span class="ev-type">'+esc(e.type)+'</span>'
        + '<span class="ev-detail">'+esc(e.detail||'')+'</span>'
        + '<span class="muted small ev-ts" title="'+esc(fmtDateTime(e.ts))+'">'+esc(fmtAgo(e.ts))+'</span></div>';
    }).join('');
  }
  async function loadEvents(){
    if(!$('#events-list'))return;
    try {
      lastEvents = await api('/api/events?limit=50'+evApiParams());
      renderEvents();
    } catch(e) {}
  }

  // панель дашборда — время обновления, refresh, пауза live
  bind('#dash-refresh','click', function(){ refreshAll(); });
  bind('#dash-pause','click', function(){
    livePaused = !livePaused;
    var b = $('#dash-pause'); if (!b) return;
    b.textContent = livePaused ? '\u25b6 Продолжить' : '\u23f8 Пауза';
    b.classList.toggle('active', livePaused);
  });

  // горячие клавиши (N — новый монитор, / — фокус поиска).
  // Не срабатывают в полях ввода и при открытых модальных окнах;
  // Escape уже обрабатывается стеклом модалок.
  document.addEventListener('keydown', function(e){
    if (e.ctrlKey || e.metaKey || e.altKey) return;
    var t = e.target, tag = (t && t.tagName) || '';
    if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT' || (t && t.isContentEditable)) return;
    if (modalStack.length) return;
    if (e.code === 'Slash'){
      var sb = $('#mon-search');
      if (sb){ e.preventDefault(); sb.focus(); }
    } else if (e.code === 'KeyN'){
      if ($('#mon-search')){ e.preventDefault(); openModal(null); }
    }
  });

  // начальная метка «Обновлено» при загрузке страницы
  // (refreshAll обновляет её на каждом цикле; здесь — первый показ)
  (function(){ var du0 = $('#dash-updated');
    if (du0) du0.textContent = new Date().toLocaleTimeString('ru-RU'); })();

  // PWA service worker (только secure context: https/localhost)
  if ('serviceWorker' in navigator && (location.protocol === 'https:' ||
      location.hostname === 'localhost' || location.hostname === '127.0.0.1')){
    window.addEventListener('load', function(){
      navigator.serviceWorker.register('/sw.js').catch(function(){});
    });
  }

  function connectSSE(){
    if (es){ try{es.close();}catch(e){} }
    es = new EventSource('/api/stream');
    es.onopen = function(){ var d=$('#live-dot'); if(d){ d.style.background='var(--up)'; d.style.boxShadow='0 0 12px var(--up)'; } var ll=$('#live-label'); if(ll) ll.textContent='онлайн'; };
    es.onerror = function(){ var d=$('#live-dot'); if(d){ d.style.background='var(--muted)'; d.style.boxShadow='none'; } var ll=$('#live-label'); if(ll) ll.textContent='офлайн'; };
    es.onmessage = function(ev){
      var d; try { d = JSON.parse(ev.data); } catch(e){ return; }
      if (d.type==='check') onCheck(d);
      else if (d.type==='monitors_changed'){ if (!livePaused) refreshAll(); }
      else if (d.type==='history_cleared') loadHistory();
      else if (d.type==='restored'){ if (!livePaused) refreshAll(); }
    };
  }
  function onCheck(d){
    var m = monIndex[d.monitorId];
    var eff = d.confirmedStatus || d.status;
    var prevStatus = m ? m.lastStatus : null;
    if (m){ m.lastStatus=eff; m.responseTime=d.responseTime; }
    var card = document.querySelector('.mon[data-id="'+d.monitorId+'"]');
    if (card){
      var badge = card.querySelector('[data-badge]');
      if (badge) badge.innerHTML = statusBadge(m && m.paused ? 'paused' : (m? m.lastStatus : eff));
      var b = card.querySelector('.meta b');
      if (b) b.textContent = d.responseTime!=null? d.responseTime+' мс':'—';
    }
    // если у этого монитора есть дети — обновить их чипы подавления
    var hasKids = false;
    for (var i=0;i<monitors.length;i++){ if (monitors[i].dependsOn === d.monitorId){ hasKids = true; break; } }
    if (hasKids) refreshDepChips(d.monitorId);
    if (prevStatus && eff!==prevStatus){
      scheduleEvents();
      var lbl = {up:'восстановлен', down:'недоступен', slow:'медленно'}[eff] || eff;
      toast((m ? m.name : d.monitorId)+': '+lbl, eff==='up' ? 'ok' : (eff==='down' ? 'err' : ''));
    }
    if (chart && m){
      var ds = null;
      for (var i=0;i<chart.data.datasets.length;i++){ if(chart.data.datasets[i]._mid===d.monitorId){ ds=chart.data.datasets[i]; break; } }
      if (ds){ ds.data.push({x:d.ts, y:d.responseTime}); chart.update('none'); }
    }
    loadSummary(); loadHistory();
  }

  var livePaused = false;  // пауза автообновления по SSE-событиям
  async function refreshAll(){
    await loadMonitors(); await loadSummary(); await loadChart(); await loadHistory(); loadEvents(); loadHistoryAnalytics(); loadSlo(); loadSparklines(); loadBackups();
    var du = $('#dash-updated');  // время последнего обновления
    if (du) du.textContent = new Date().toLocaleTimeString('ru-RU');
  }

  // ─── массовые операции + SLO  ─────────────────────────────────────
  function selectedIds(){
    return Array.prototype.map.call(document.querySelectorAll('.msel:checked'),
      function(cb){ return cb.getAttribute('data-id'); });
  }
  function updateBulkBar(){
    var n = selectedIds().length;
    $('#bulk-count').textContent = n;
    $('#bulk-bar').hidden = (n === 0);
    // Синхронизация чекбокса «выбрать все»
    var sa = $('#mon-sel-all');
    if (sa){
      var all = document.querySelectorAll('.msel');
      sa.checked = all.length > 0 && n === all.length;
    }
  }
  document.addEventListener('change', function(e){
    if (e.target.classList && e.target.classList.contains('msel')) updateBulkBar();
  });
  bind('#bulk-clear','click', function(){
    document.querySelectorAll('.msel').forEach(function(cb){ cb.checked = false; });
    updateBulkBar();
  });
  // «Выбрать все» — отображаемые (отфильтрованные) мониторы
  bind('#mon-sel-all','change', function(){
    var on = this.checked;
    document.querySelectorAll('.msel').forEach(function(cb){ cb.checked = on; });
    updateBulkBar();
  });
  bind('#bulk-bar','click', async function(e){
    var b = e.target.closest('[data-bulk]');
    if (!b) return;
    var action = b.getAttribute('data-bulk');
    var ids = selectedIds();
    if (!ids.length) return;
    if (action === 'delete' && !confirm('Удалить выбранные мониторы ('+ids.length+' шт.)?')) return;
    var body = {ids: ids, action: action};
    if (action === 'tag' || action === 'untag'){
      body.tags = $('#bulk-tags').value.trim();
      if (!body.tags){ toast('Укажите теги через запятую','err'); return; }
    }
    try {
      var r = await api('/api/monitors/bulk', {method:'POST',
        headers:{'Content-Type':'application/json'}, body: JSON.stringify(body)});
      toast('Массовая операция выполнена: '+r.affected+' шт.','ok');
      document.querySelectorAll('.msel').forEach(function(cb){ cb.checked = false; });
      updateBulkBar();
      await refreshAll();
    } catch(err){ toast('Ошибка массовой операции','err'); }
  });
  async function loadSlo(){
    if(!$('#slo-list'))return;
    var el = $('#slo-list');
    if (!el) return;
    try {
      var d = await api('/api/slo?days=30');
      var rows = d.monitors || [];
      if (!rows.length){ el.innerHTML = '<p class="muted small" style="padding:10px 16px">Мониторов нет.</p>'; return; }
      el.innerHTML = rows.map(function(s){
        var mark = s.state==='ok' ? '&#9989;' : (s.state==='breached' ? '&#9940;' : '&#9898;');
        var up = s.uptime!=null ? s.uptime+'%' : '—';
        var rem = s.remainingMinutes!=null ? s.remainingMinutes+' мин' : '—';
        return '<div class="event-row"><span class="ev-ic">'+mark+'</span>'
          + '<span class="ev-name">'+esc(s.name)+'</span>'
          + '<span class="ev-detail">цель '+esc(s.target)+'% · доступность 30д '+esc(up)
          + ' · бюджет: осталось '+esc(rem)+' (из '+esc(s.budgetMinutes)+' мин)</span></div>';
      }).join('');
    } catch(e){
      el.innerHTML = '<p class="muted small" style="padding:10px 16px">Ошибка загрузки SLO.</p>';
    }
  }

  // ─── бэкапы БД — список, создание, восстановление ──────────────
  async function loadBackups(){
    var el = $('#bk-list'); if (!el) return;
    try {
      var d = await api('/api/backups');
      if (d && d.intervalHours) {
        $('#bk-info').textContent = 'плановый — каждые ' + d.intervalHours + 'ч, хранится ' + d.keep;
      }
      var bks = (d && d.backups) || [];
      if (!bks.length){
        el.innerHTML = '<p class="muted small" style="padding:10px 16px">Бэкапов ещё нет — первый создастся автоматически.</p>';
        return;
      }
      el.innerHTML = bks.map(function(b){
        var t = Date.parse(b.created);
        // integrity-бейдж (ok/corrupt/unknown) — quick_check на сервере
        var ig = b.integrity === 'ok'
          ? '<span class="bk-ok" title="PRAGMA quick_check: файл цел">ok</span>'
          : b.integrity === 'corrupt'
          ? '<span class="bk-bad" title="Битый файл: quick_check не прошёл">corrupt</span>'
          : '<span class="bk-unk" title="Проверка не выполнена (потолок времени или ошибка)">unknown</span>';
        return '<div class="event-row"><span class="ev-name mono">'+esc(b.name)+'</span>'
          + ig
          + '<span class="muted small">'+Math.max(1, Math.round((b.size||0)/1024))+' КБ · '+(isNaN(t)?esc(b.created):fmtDateTime(t))+'</span>'
          + '<span class="spacer" style="flex:1"></span>'
          + '<a class="btn sm" href="/api/backups/'+encodeURIComponent(b.name)+'/download" download title="Скачать файл бэкапа (off-site хранение)" style="text-decoration:none">\u2193 файл</a>'
          + '<button class="btn sm" data-bkrestore="'+esc(b.name)+'" title="Восстановить БД из этого бэкапа">Восстановить</button></div>';
      }).join('');
    } catch(e){
      el.innerHTML = '<p class="muted small" style="padding:10px 16px">Ошибка загрузки списка бэкапов.</p>';
    }
  }
  bind('#bk-create','click', async function(){
    try {
      var r = await api('/api/backups', {method:'POST'});
      toast('Бэкап создан: '+r.name, 'ok');
      loadBackups();
    } catch(e){ toast('Ошибка: '+e.message, 'err'); }
  });
  bind('#bk-refresh','click', loadBackups);
  bind('#bk-list','click', async function(e){
    var b = e.target.closest('[data-bkrestore]'); if (!b) return;
    var name = b.getAttribute('data-bkrestore');
    if (!confirm('Восстановить базу из бэкапа '+name+'?\nТекущее состояние сохранится в бэкап pre-restore.')) return;
    try {
      await api('/api/backups/restore', {method:'POST',
        headers:{'Content-Type':'application/json'}, body: JSON.stringify({name:name})});
      toast('База восстановлена', 'ok');
      await refreshAll();
      if (PAGE==='settings'){ location.reload(); return; }
    } catch(e){ toast('Ошибка: '+e.message, 'err'); }
  });

  document.addEventListener('click', function(e){
    var t = e.target.closest('[data-act]');
    if (!t) return;
    var id = t.getAttribute('data-id'), act = t.getAttribute('data-act');
    if (act==='ping') pingMonitor(id);
    else if (act==='pause') togglePause(id);
    else if (act==='dup') duplicateMonitor(id);
    else if (act==='hbkey') showHbKey(id);
    else if (act==='edit') openModal(monIndex[id]);
    else if (act==='del') deleteMonitor(id);
    else if (act==='detail') openDetail(id);
  });
  bind('#add-btn','click', function(){ openModal(null); });
  // CTA внутри empty-state — та же модалка, что и у главной кнопки
  bind('#empty-cta','click', function(){ openModal(null); });
  bind('#events-refresh','click', function(){ loadEvents(); });
  bind('#events-filter','change', function(){
    try { var p = new URLSearchParams(location.search);
      if (this.value) p.set('type', this.value); else p.delete('type');
      var q = p.toString(); history.replaceState({},'',location.pathname+(q?'?'+q:'')); } catch(e){}
    renderEvents();
  });
  // Серверные фильтры журнала — URL ?q=&from=&to=, поиск с дебаунсом
  var evQTimer = null;
  bind('#events-q','input', function(){
    if (evQTimer) clearTimeout(evQTimer);
    evQTimer = setTimeout(function(){ evQTimer = null; syncEvUrl(); loadEvents(); }, 350);
  });
  bind('#events-from','change', function(){ syncEvUrl(); loadEvents(); evRetHint(); });
  bind('#events-to','change', function(){ syncEvUrl(); loadEvents(); evRetHint(); });
  bind('#events-csv','click', function(){ location.href='/api/events/export'; });
  bind('#mon-search','input', function(){ monSearch = this.value; try{localStorage.setItem('sm_mon_search',monSearch);}catch(e){} renderMonitors(); });
  bind('#mon-status-filter','change', function(){ monStatusFilter = this.value; try{localStorage.setItem('sm_mon_status',monStatusFilter);}catch(e){} renderMonitors(); });
  bind('#mon-tag-filter','change', function(){ monTagFilter = this.value; try{localStorage.setItem('sm_mon_tag',monTagFilter);}catch(e){} renderMonitors(); });
  // сортировка
  (function(){ var ss = $('#mon-sort'); if (ss) ss.value = monSort; })();
  bind('#mon-sort','change', function(){ monSort = this.value; try{localStorage.setItem('sm_mon_sort',monSort);}catch(e){} renderMonitors(); });
  bind('#hm-mon','change', function(){ hmMid = this.value; incShowAll = false; loadHistoryAnalytics(); });
  (function(){
    var ds = $('#inc-days'); if (ds) ds.value = String(incDays);   // Восстановление окна после reload
  })();
  bind('#inc-days','change', function(){
    incDays = parseInt(this.value, 10) || 30;
    if ([7,30,90].indexOf(incDays) < 0) incDays = 30;
    try { localStorage.setItem('sm_inc_days', String(incDays)); } catch(e){}
    incShowAll = false;
    renderIncidents();
  });
  bind('#inc-csv','click', function(){
    if(!hmMid){ toast('Нет мониторов','err'); return; }
    location.href='/api/incidents/export?monitorId='+encodeURIComponent(hmMid)+'&days='+incDays;
  });
  bind('#modal-x','click', closeModal);
  bind('#modal-cancel','click', closeModal);
  bind('#modal-save','click', saveMonitor);
  bind('#modal','click', function(e){ if(e.target===this) closeModal(); });
  bind('#export-btn','click', function(){ location.href='/api/export?format=csv'; });
  bind('#clear-hist','click', async function(){
    if(!confirm('Очистить всю историю проверок?')) return;
    try { await api('/api/history',{method:'DELETE'}); toast('История очищена','ok'); loadHistory(); } catch(e){ toast('Ошибка','err'); }
  });
  setInterval(function(){ updateChartRange(); if(chart) chart.update('none'); }, 60000);

  // ── Ctrl/Cmd+K — быстрая панель (страницы + мониторы) ──
  var paletteEl = null;
  function paletteClose(){ if (paletteEl){ paletteEl.remove(); paletteEl = null; } }
  async function paletteOpen(){
    if (paletteEl){ paletteClose(); return; }
    var ov = document.createElement('div');
    ov.id = 'palette-overlay';
    ov.innerHTML = '<div class="palette" role="dialog" aria-label="Быстрый переход">'
      + '<input id="palette-q" type="text" placeholder="Страницы и мониторы…" autocomplete="off">'
      + '<div id="palette-list" class="palette-list"></div></div>';
    document.body.appendChild(ov);
    paletteEl = ov;
    var qi = ov.querySelector('#palette-q');
    var listEl = ov.querySelector('#palette-list');
    var pages = [
      {t:'Дашборд', h:'/dashboard'}, {t:'Мониторы', h:'/monitors'},
      {t:'Журнал', h:'/journal'}, {t:'Настройки', h:'/settings'},
      {t:'Граф зависимостей', h:'/deps'}, {t:'Публичная страница', h:'/status'}
    ];
    var mons = [];
    try { mons = await api('/api/monitors'); } catch(e){ mons = []; }
    function palRender(){
      var q = (qi.value||'').trim().toLowerCase();
      var rows = pages.filter(function(p){ return !q || p.t.toLowerCase().indexOf(q)>=0; })
        .map(function(p){ return {t:p.t, h:p.h, sub:'страница'}; });
      var mrows = mons.filter(function(m){ return !q || (m.name||'').toLowerCase().indexOf(q)>=0; })
        .slice(0,8)
        .map(function(m){ return {t:m.name, h:'/monitors?monitor='+encodeURIComponent(m.id),
          sub:'монитор · '+(m.paused?'пауза':(m.lastStatus||'—'))}; });
      listEl.innerHTML = rows.concat(mrows).map(function(r){
        return '<div class="palette-item" data-h="'+esc(r.h)+'"><span>'+esc(r.t)+'</span>'
          + '<span class="muted small">'+esc(r.sub)+'</span></div>';
      }).join('') || '<div class="palette-item muted">Ничего не найдено</div>';
      var first = listEl.querySelector('.palette-item[data-h]');
      if (first) first.classList.add('active');
    }
    palRender();
    qi.focus();
    qi.addEventListener('input', palRender);
    ov.addEventListener('click', function(e){
      if (e.target === ov){ paletteClose(); return; }
      var it = e.target.closest ? e.target.closest('.palette-item[data-h]') : null;
      if (it) location.href = it.getAttribute('data-h');
    });
    qi.addEventListener('keydown', function(e){
      var items = Array.prototype.slice.call(listEl.querySelectorAll('.palette-item[data-h]'));
      if (e.key === 'Escape'){ e.preventDefault(); paletteClose(); }
      else if (e.key === 'Enter'){
        var act = listEl.querySelector('.palette-item.active[data-h]') || items[0];
        if (act){ e.preventDefault(); location.href = act.getAttribute('data-h'); }
      } else if (e.key === 'ArrowDown' || e.key === 'ArrowUp'){
        if (!items.length) return;
        e.preventDefault();
        var cur = -1;
        items.forEach(function(x, i){ if (x.classList.contains('active')) cur = i; });
        var nxt = e.key === 'ArrowDown' ? (cur+1)%items.length : (cur-1+items.length)%items.length;
        items.forEach(function(x){ x.classList.remove('active'); });
        items[nxt].classList.add('active');
        if (items[nxt].scrollIntoView) items[nxt].scrollIntoView({block:'nearest'});
      }
    });
  }
  document.addEventListener('keydown', function(e){
    if ((e.ctrlKey || e.metaKey) && !e.altKey && (e.key === 'k' || e.key === 'K')){
      e.preventDefault(); e.stopPropagation(); paletteOpen();
    } else if (e.key === 'Escape' && paletteEl){
      paletteClose();
    }
  }, true);

  window.addEventListener('popstate', function(){
    var mid = new URLSearchParams(location.search).get('monitor');
    var dm = $('#detail-modal');
    if (!dm) return;
    if (mid && monIndex[mid]) { openDetail(mid, true); }
    else { dm.classList.remove('open'); closeModalA11y(dm); if (detailChart){ try{ detailChart.destroy(); }catch(e){} detailChart = null; } }
  });

  // ── SVG-граф зависимостей (/deps) ────────────────────────────────
  // Источник — /api/monitors (dependsOn), нового эндпоинта нет (#14e).
  // Раскладка детерминирована: узлы сортируются по (name, id), ряды — по глубине;
  // два рендера дают одинаковый DOM-порядок (#14f). Зум не реализован (по пину).
  var DEPS_ROW_H = 110, DEPS_SPACING = 150, DEPS_MARGIN = 60, DEPS_R = 24;
  function depsStatusColor(st){
    if (st === 'up') return '#3fb950';
    if (st === 'down') return '#f85149';
    if (st === 'slow') return '#d29922';
    return '#30363d'; // paused / unknown
  }
  function depsStatusLabel(st){
    return ({up:'Up', down:'Down', slow:'Slow', paused:'Пауза'})[st] || 'Нет данных';
  }
  async function renderDeps(){
    var svg = $('#deps-svg'); if (!svg) return;
    var wrap = $('#deps-wrap'), empty = $('#deps-empty'), stats = $('#deps-stats');
    var monitors;
    try { monitors = await api('/api/monitors'); }
    catch(e){ toast('Не удалось загрузить граф: ' + e.message, 'err'); return; }
    if (!monitors.length){
      // #14c: 0 мониторов — empty-state, не пустая рамка
      svg.innerHTML = ''; if (wrap) wrap.style.display = 'none';
      if (empty) empty.style.display = '';
      if (stats) stats.textContent = '';
      return;
    }
    if (empty) empty.style.display = 'none';
    if (wrap) wrap.style.display = '';
    // #14f: детерминированный порядок — имя, затем id
    var nodes = monitors.slice().sort(function(a, b){
      return a.name < b.name ? -1 : a.name > b.name ? 1 : (a.id < b.id ? -1 : 1);
    });
    var byId = {}; nodes.forEach(function(n){ byId[n.id] = n; });
    function parentOf(n){
      var p = n.dependsOn && byId[n.dependsOn];
      return (p && p.id !== n.id) ? p : null; // self-reference и dangling — не рёбра
    }
    // Рёбра ребёнок->родитель; dangling dependsOn игнорируется (узел изолирован, #14c)
    var edges = [];
    nodes.forEach(function(n){ var p = parentOf(n); if (p) edges.push({c: n.id, p: p.id}); });
    // Поиск циклов — функциональный граф (узел <=1 родитель): обход цепи
    // из каждого узла; повтор узла цепи => цикл = сегмент от повторённого узла
    // до конца цепи. Узлы и рёбра каждого цикла помечаются отдельно (контур красный).
    var cycN = {}, cycE = {};
    nodes.forEach(function(n){
      var path = [], pos = {}, cur = n;
      while (cur){
        if (pos[cur.id] != null){
          var k = pos[cur.id], L = path.length;
          for (var i = k; i < L; i++) cycN[path[i].id] = true;
          for (var i = k; i < L - 1; i++) cycE[path[i].id + '>' + path[i + 1].id] = true;
          cycE[path[L - 1].id + '>' + path[k].id] = true;
          break;
        }
        pos[cur.id] = path.length; path.push(cur);
        cur = parentOf(cur);
      }
    });
    // Глубина: корень = 0; ребёнок = родитель+1; узлы цикла — уровень 1 (один ряд),
    // нециклические дети узлов цикла — 2. Мемоизация, рекурсия не зациклится.
    var depth = {};
    function depthOf(n){
      if (depth[n.id] != null) return depth[n.id];
      if (cycN[n.id]) return (depth[n.id] = 1);
      var p = parentOf(n);
      return (depth[n.id] = p ? depthOf(p) + 1 : 0);
    }
    nodes.forEach(depthOf);
    var rows = {};
    nodes.forEach(function(n){ var d = depth[n.id]; (rows[d] = rows[d] || []).push(n); });
    var maxDepth = 0, maxCount = 0;
    Object.keys(rows).forEach(function(d){
      maxDepth = Math.max(maxDepth, +d);
      maxCount = Math.max(maxCount, rows[d].length);
    });
    var W = Math.max(720, maxCount * DEPS_SPACING + 2 * DEPS_MARGIN);
    var H = (maxDepth + 1) * DEPS_ROW_H + 2 * DEPS_MARGIN;
    var xy = {};
    Object.keys(rows).forEach(function(d){
      var row = rows[d], off = (maxCount - row.length) * DEPS_SPACING / 2;
      row.forEach(function(n, i){
        xy[n.id] = { x: DEPS_MARGIN + off + (i + 0.5) * DEPS_SPACING,
                     y: DEPS_MARGIN + (+d) * DEPS_ROW_H };
      });
    });
    var s = '<defs>'
      + '<marker id="deps-ar" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0 0 L10 5 L0 10 z" fill="#8b949e"/></marker>'
      + '<marker id="deps-ar-red" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0 0 L10 5 L0 10 z" fill="#f85149"/></marker>'
      + '</defs>';
    edges.forEach(function(e){
      var a = xy[e.c], b = xy[e.p]; if (!a || !b) return;
      var red = !!cycE[e.c + '>' + e.p];
      s += '<line data-deps-edge="'+e.c+'>'+e.p+'" x1="'+a.x+'" y1="'+(a.y - DEPS_R)+'"'
        + ' x2="'+b.x+'" y2="'+(b.y + DEPS_R)+'"'
        + ' stroke="'+(red ? '#f85149' : '#8b949e')+'" stroke-width="'+(red ? 2.5 : 1.5)+'"'
        + (red ? '' : ' opacity="0.65"')
        + ' marker-end="url(#'+(red ? 'deps-ar-red' : 'deps-ar')+')"/>';
    });
    var cycCount = 0;
    nodes.forEach(function(n){
      var p = xy[n.id];
      var st = n.paused ? 'paused' : (n.lastStatus || 'unknown');
      var inCyc = !!cycN[n.id]; if (inCyc) cycCount++;
      var label = n.name.length > 18 ? n.name.slice(0, 17) + '…' : n.name;
      s += '<g data-deps-node="'+n.id+'">'
        + '<title>'+esc(n.name)+' — '+depsStatusLabel(st)+(inCyc ? ' (в цикле зависимостей)' : '')+'</title>'
        + '<circle cx="'+p.x+'" cy="'+p.y+'" r="'+DEPS_R+'" fill="'+depsStatusColor(st)+'"'
        + ' stroke="'+(inCyc ? '#f85149' : '#8b949e')+'" stroke-width="'+(inCyc ? 3 : 1)+'"/>'
        + '<text x="'+p.x+'" y="'+(p.y + DEPS_R + 16)+'" text-anchor="middle" font-size="12"'
        + ' fill="'+(inCyc ? '#f85149' : '#c9d1d9')+'">'+esc(label)+'</text></g>';
    });
    svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
    svg.setAttribute('width', W); svg.setAttribute('height', H);
    svg.innerHTML = s;
    if (stats) stats.textContent = nodes.length + ' узлов · ' + edges.length + ' рёбер · '
      + (cycCount ? cycCount + ' в циклах' : 'циклов нет');
  }
  bind('#deps-refresh', 'click', renderDeps);

  (async function(){
    // Контекст страниц — фильтр журнала из URL, поиск/фильтры мониторов из localStorage
    var fe0 = $('#events-filter');
    if (fe0){ var t0 = new URLSearchParams(location.search).get('type'); if (t0) fe0.value = t0; }
    // Восстановление контекста журнала из URL (?q=&from=&to=)
    var up0 = new URLSearchParams(location.search);
    var q0 = $('#events-q'); if (q0) q0.value = up0.get('q') || '';
    var fr0 = $('#events-from'); if (fr0) fr0.value = up0.get('from') || '';
    var to0 = $('#events-to'); if (to0) to0.value = up0.get('to') || '';
    evRetHint();   // подсказка для восстановленных из URL дат
    var ms0 = $('#mon-search'); if (ms0) ms0.value = monSearch;
    var sf0 = $('#mon-status-filter'); if (sf0) sf0.value = monStatusFilter;
    initChart();
    bindChartTip();   // DOM-тултип эпизодов
    await loadMonitors(); await loadSummary(); await loadChart(); await loadHistory();
    loadEvents(); loadHistoryAnalytics(); loadSlo(); loadSparklines(); loadBackups();
    if (PAGE === 'deps') renderDeps();   // граф зависимостей
    connectSSE();
    var mid0 = new URLSearchParams(location.search).get('monitor');
    if (mid0 && $('#detail-modal') && monIndex[mid0]) openDetail(mid0, true);
  })();
})();