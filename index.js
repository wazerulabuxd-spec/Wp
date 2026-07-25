const express  = require('express');
const http     = require('http');
const { Server } = require('socket.io');
const { Client, LocalAuth } = require('whatsapp-web.js');
const qrcode   = require('qrcode');
const multer   = require('multer');
const path     = require('path');
const fs       = require('fs');

const app    = express();
const server = http.createServer(app);
const io     = new Server(server);
const upload = multer({ storage: multer.memoryStorage() });
const PORT   = process.env.PORT || 3000;

app.use(express.json());

// ── Persistent storage ────────────────────────────────────────────────────────
const DATA_DIR  = path.join(__dirname, 'data');
const MSG_FILE  = path.join(DATA_DIR, 'messages.json');
const CFG_FILE  = path.join(DATA_DIR, 'config.json');

function ensureDir() {
  if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
}

function loadMessages() {
  try { return JSON.parse(fs.readFileSync(MSG_FILE, 'utf-8')); } catch (_) { return []; }
}
function saveMessages(lines) {
  ensureDir();
  fs.writeFileSync(MSG_FILE, JSON.stringify(lines));
}

function loadConfig() {
  try { return JSON.parse(fs.readFileSync(CFG_FILE, 'utf-8')); }
  catch (_) { return { targetId: '', delay: 2200, typingMs: 1200, mentionId: '', prefix: '' }; }
}
function saveConfig(cfg) {
  ensureDir();
  fs.writeFileSync(CFG_FILE, JSON.stringify(cfg));
}

let savedMessages = loadMessages();
let savedConfig   = loadConfig();

// ── Runtime state ─────────────────────────────────────────────────────────────
let client      = null;
let isReady     = false;
let spamRunning = false;
let abortCtrl   = null;
let msgLog      = [];
let cachedChats = [];

// ── Helpers ───────────────────────────────────────────────────────────────────
const sleep = ms => new Promise(r => setTimeout(r, ms));

function logEntry(entry) {
  msgLog.unshift(entry);
  if (msgLog.length > 500) msgLog.pop();
  io.emit('log_entry', entry);
}

async function fetchAndBroadcastChats() {
  if (!client || !isReady) return;
  try {
    const chats = await client.getChats();
    cachedChats = chats
      .filter(c => c.isGroup || !c.isGroup)          // groups + DMs
      .sort((a, b) => (b.timestamp || 0) - (a.timestamp || 0))
      .map(c => ({
        id:      c.id._serialized,
        name:    c.name || c.id.user || c.id._serialized,
        isGroup: c.isGroup,
        unread:  c.unreadCount || 0,
        ts:      c.timestamp   || 0
      }));
    io.emit('chats', cachedChats);
  } catch (e) {
    console.error('getChats error:', e.message);
  }
}

// ── HTML ──────────────────────────────────────────────────────────────────────
const HTML = `<!DOCTYPE html>
<html lang="tr">
<head>
<meta charset="UTF-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>WhatsApp Bot</title>
<script src="/socket.io/socket.io.js"></script>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{background:#111;color:#e0e0e0;font-family:'Segoe UI',sans-serif;padding:14px}
.wrap{max-width:520px;margin:0 auto}
h1{text-align:center;color:#25d366;font-size:1.1rem;margin-bottom:10px}

/* Status bar */
.sbar{display:flex;align-items:center;gap:8px;background:#1a1a1a;border-radius:8px;padding:8px 12px;margin-bottom:10px;font-size:.83rem}
.dot{width:10px;height:10px;border-radius:50%;background:#555;flex-shrink:0;transition:.3s}
.dot.green{background:#25d366}.dot.orange{background:#f39c12}.dot.yellow{background:#f0c040}
#ccnt{margin-left:auto;color:#666;font-size:.77rem}

/* QR */
.qr-box{background:#1a1a1a;border-radius:10px;padding:18px;text-align:center;min-height:220px;display:flex;flex-direction:column;align-items:center;justify-content:center;margin-bottom:10px}
#qr-img{width:210px;height:210px;background:#fff;padding:8px;border-radius:8px;display:none}
.ql{color:#888;font-size:.83rem;margin-top:8px}
.qh{color:#555;font-size:.75rem;margin-top:3px}

/* Sections */
.sec{background:#1a1a1a;border-radius:10px;padding:12px;margin-bottom:10px}
label{display:block;color:#aaa;font-size:.8rem;margin-bottom:4px}
input[type=text],input[type=number],input[type=search]{width:100%;background:#222;border:1px solid #2e2e2e;border-radius:6px;color:#e0e0e0;padding:8px 10px;font-size:.86rem;outline:none}
input:focus{border-color:#25d366}

/* Upload */
.drop{border:2px dashed #2e2e2e;border-radius:8px;padding:14px;text-align:center;cursor:pointer;transition:.2s;margin-bottom:6px}
.drop:hover,.drop.over{border-color:#25d366;background:#1a271a}
.drop .ico{font-size:1.6rem}.drop p{color:#666;font-size:.78rem;margin-top:3px}
.fok{color:#25d366;font-size:.79rem;display:none;margin-bottom:6px}
.prev{max-height:140px;overflow-y:auto;display:none;margin-top:6px}

/* Prefix badge */
.prefix-row{display:flex;gap:8px;align-items:flex-end}
.prefix-row>div{flex:1}
.badge-prev{background:#25d366;color:#000;font-size:.72rem;border-radius:6px;padding:3px 8px;white-space:nowrap;align-self:center;display:none}

/* Buttons */
.brow{display:flex;gap:8px;margin-bottom:10px}
button{flex:1;padding:10px;border:none;border-radius:7px;font-size:.88rem;font-weight:700;cursor:pointer;transition:.15s}
.bgo{background:#25d366;color:#000}.bgo:hover{background:#1fba57}
.bstop{background:#e74c3c;color:#fff}.bstop:hover{background:#c0392b}
.bload{flex:0 0 auto;padding:9px 13px;background:#2a2a2a;color:#ccc;font-size:.8rem}.bload:hover{background:#333}
button:disabled{opacity:.32;cursor:not-allowed}

/* Typing bar */
.tbar{display:none;align-items:center;gap:10px;background:#1a271a;border:1px solid #25d366;border-radius:8px;padding:7px 12px;margin-bottom:8px;font-size:.8rem;color:#25d366}
.tbar.show{display:flex}
.dots span{display:inline-block;width:6px;height:6px;border-radius:50%;background:#25d366;margin:0 2px;animation:bl 1.2s infinite}
.dots span:nth-child(2){animation-delay:.2s}.dots span:nth-child(3){animation-delay:.4s}
@keyframes bl{0%,80%,100%{transform:scale(1);opacity:.4}40%{transform:scale(1.3);opacity:1}}
.pulse{text-align:center;color:#f0c040;font-size:.79rem;margin-bottom:8px;display:none;animation:pu 1s infinite}
@keyframes pu{0%,100%{opacity:1}50%{opacity:.3}}

/* Chat list */
.cl{max-height:170px;overflow-y:auto;margin-top:6px}
.ci{display:flex;align-items:center;gap:7px;padding:6px 8px;border-radius:6px;cursor:pointer;transition:.15s}
.ci:hover{background:#222}.ci.sel{background:#1a271a;border-left:3px solid #25d366}
.badge{font-size:.67rem;padding:1px 6px;border-radius:10px;font-weight:700;background:#25d366;color:#000;flex-shrink:0}
.badge.g{background:#3498db}.badge.dm{background:#8e44ad}
.cn{font-size:.83rem;flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.unr{font-size:.71rem;color:#25d366;flex-shrink:0}
.empty{color:#555;font-size:.79rem;padding:8px;text-align:center}

/* Tables */
table{width:100%;border-collapse:collapse;font-size:.79rem}
th{background:#222;color:#777;padding:5px 7px;text-align:left;position:sticky;top:0}
td{padding:5px 7px;border-bottom:1px solid #1e1e1e;color:#ccc;word-break:break-word;vertical-align:top}
tr:nth-child(even) td{background:#181818}
.n{width:32px;color:#555!important}
.log-wrap{max-height:300px;overflow-y:auto}
.tc{white-space:nowrap;color:#555;font-size:.72rem;width:55px}
.tg{color:#666;font-size:.72rem;width:110px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.sent{color:#25d366;font-weight:600}.err{color:#e74c3c;font-size:.72rem}.rcv{color:#3498db}.typing-s{color:#f0c040}

::-webkit-scrollbar{width:4px;height:4px}
::-webkit-scrollbar-track{background:#181818}
::-webkit-scrollbar-thumb{background:#2e2e2e;border-radius:4px}
</style>
</head>
<body>
<div class="wrap">
  <h1>🤖 WhatsApp Bot</h1>

  <!-- Status -->
  <div class="sbar">
    <div class="dot" id="dot"></div>
    <span id="stxt">Bağlanıyor…</span>
    <span id="ccnt">0 sohbet</span>
  </div>

  <!-- QR -->
  <div class="qr-box" id="qr-box">
    <span id="qr-wait">⏳ QR Kod Yükleniyor…</span>
    <img id="qr-img" alt="QR"/>
    <div class="ql" id="qr-sub"></div>
    <div class="qh">WhatsApp → Bağlı Cihazlar → Cihaz Ekle</div>
  </div>

  <!-- Target -->
  <div class="sec">
    <label>Hedef ID (numara@c.us veya grup@g.us)</label>
    <input type="text" id="tid" placeholder="905551112233@c.us"/>
  </div>

  <!-- Prefix / mention -->
  <div class="sec">
    <label>Etiket / Mention (numara — her mesajın başına eklenir)</label>
    <div class="prefix-row">
      <div>
        <input type="text" id="mentionNum" placeholder="905551112233" oninput="updatePrefix()"/>
      </div>
      <span class="badge-prev" id="badge-prev"></span>
    </div>
    <div style="margin-top:6px">
      <label>Ek Prefix (isteğe bağlı — boş bırakabilirsiniz)</label>
      <input type="text" id="prefixTxt" placeholder="örn: 🔥 veya [BOT]" oninput="updatePrefix()"/>
    </div>
    <div style="margin-top:6px;color:#555;font-size:.75rem" id="preview-line">Önizleme: —</div>
  </div>

  <!-- Speed -->
  <div class="sec" style="display:flex;gap:10px">
    <div style="flex:1">
      <label>Hız (ms)</label>
      <input type="number" id="delay" value="2200" min="500" step="100"/>
    </div>
    <div style="flex:1">
      <label>Typing süresi (ms)</label>
      <input type="number" id="typingMs" value="1200" min="0" step="100"/>
    </div>
  </div>

  <!-- TXT Upload -->
  <div class="sec">
    <label>.txt Yükle — her satır 1 mesaj &nbsp;·&nbsp; sonsuz döngü &nbsp;·&nbsp; <b style="color:#25d366">kalıcı</b></label>
    <div class="drop" id="drop" onclick="document.getElementById('fi').click()">
      <input type="file" id="fi" accept=".txt" style="display:none"/>
      <div class="ico">📄</div>
      <p>Tıkla veya sürükle bırak — .txt</p>
    </div>
    <div class="fok" id="fok"></div>
    <div class="prev" id="prev">
      <table><thead><tr><th class="n">#</th><th>Mesaj</th></tr></thead>
      <tbody id="pbody"></tbody></table>
    </div>
  </div>

  <!-- Typing / pulse -->
  <div class="tbar" id="tbar">
    <div class="dots"><span></span><span></span><span></span></div>
    <span id="tbar-txt">Yazıyor efekti gönderiliyor…</span>
  </div>
  <div class="pulse" id="pulse">🔄 Gönderiliyor…</div>

  <!-- Spam buttons -->
  <div class="brow">
    <button class="bgo" id="bgo" disabled>▶ Spam Başlat</button>
    <button class="bstop" id="bstop" disabled>⏹ Durdur</button>
  </div>

  <!-- Chats -->
  <div class="sec">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:7px">
      <label style="margin:0">Sohbet Listesi</label>
      <button class="bload" onclick="loadChats()">🔄 Yükle</button>
    </div>
    <input type="search" id="csearch" placeholder="Ara…" oninput="filterChats()" style="margin-bottom:7px"/>
    <div style="display:flex;gap:6px;margin-bottom:7px;font-size:.75rem">
      <button onclick="filterType('all')"   id="ft-all" style="flex:1;padding:5px;border-radius:5px;border:1px solid #333;background:#222;color:#aaa;cursor:pointer">Tümü</button>
      <button onclick="filterType('group')" id="ft-grp" style="flex:1;padding:5px;border-radius:5px;border:1px solid #333;background:#222;color:#aaa;cursor:pointer">Gruplar</button>
      <button onclick="filterType('dm')"    id="ft-dm"  style="flex:1;padding:5px;border-radius:5px;border:1px solid #333;background:#222;color:#aaa;cursor:pointer">DM</button>
    </div>
    <div class="cl" id="chats"><div class="empty">QR okutunca otomatik yüklenir</div></div>
  </div>

  <!-- Log -->
  <div class="sec">
    <div style="display:flex;justify-content:space-between;margin-bottom:7px">
      <label style="margin:0">Mesaj Geçmişi</label>
      <span id="lcnt" style="color:#555;font-size:.77rem">0 kayıt</span>
    </div>
    <div class="log-wrap">
      <table>
        <thead><tr>
          <th class="tc">Saat</th><th class="tg">Hedef</th>
          <th>Mesaj</th><th style="width:60px">Durum</th>
        </tr></thead>
        <tbody id="lbody"></tbody>
      </table>
    </div>
  </div>
</div>

<script>
const socket = io();
let msgs=[], ready=false, running=false, lc=0, allChats=[], typeFilter='all';

// ── Init: load saved data from server ────────────────────────────────────────
(async()=>{
  try {
    const r = await fetch('/api/data');
    const d = await r.json();
    if(d.messages && d.messages.length){
      msgs = d.messages;
      showMsgs(msgs, '(sunucudan yüklendi)', msgs.length+' mesaj kalıcı');
    }
    if(d.config){
      const c=d.config;
      if(c.targetId) document.getElementById('tid').value=c.targetId;
      if(c.delay)    document.getElementById('delay').value=c.delay;
      if(c.typingMs) document.getElementById('typingMs').value=c.typingMs;
      if(c.mentionNum) document.getElementById('mentionNum').value=c.mentionNum;
      if(c.prefix)   document.getElementById('prefixTxt').value=c.prefix;
      updatePrefix();
    }
    btn();
  } catch(_){}
})();

// ── Socket ────────────────────────────────────────────────────────────────────
socket.on('status',({connected,message})=>{
  document.getElementById('stxt').textContent=message;
  document.getElementById('dot').className='dot '+(connected?'green':'yellow');
});
socket.on('ready',r=>{
  ready=r; btn();
  document.getElementById('qr-box').style.display=r?'none':'flex';
  if(!r){document.getElementById('qr-img').style.display='none';document.getElementById('qr-wait').style.display='block';}
});
socket.on('qr',url=>{
  const img=document.getElementById('qr-img');
  img.src=url; img.style.display='block';
  document.getElementById('qr-wait').style.display='none';
  document.getElementById('qr-sub').textContent='📱 QR kodu okutun';
  document.getElementById('qr-box').style.display='flex';
});
socket.on('chats',list=>{
  allChats=list;
  document.getElementById('ccnt').textContent=list.length+' sohbet';
  renderChats(filtered());
});
socket.on('full_log',log=>{document.getElementById('lbody').innerHTML='';log.forEach(addRow);lc=log.length;uc();});
socket.on('log_entry',e=>{document.getElementById('lbody').insertBefore(mkRow(e),document.getElementById('lbody').firstChild);lc++;uc();});
socket.on('typing_state',({active,target})=>{
  const b=document.getElementById('tbar');
  if(active){document.getElementById('tbar-txt').textContent='✍️ Yazıyor: '+sid(target);b.classList.add('show');}
  else b.classList.remove('show');
});
socket.on('spam_stopped',()=>{
  running=false;btn();
  document.getElementById('pulse').style.display='none';
  document.getElementById('tbar').classList.remove('show');
});

// ── File upload ───────────────────────────────────────────────────────────────
const fi=document.getElementById('fi');
const drop=document.getElementById('drop');
fi.addEventListener('change',()=>handleFile(fi.files[0]));
drop.addEventListener('dragover',e=>{e.preventDefault();drop.classList.add('over');});
drop.addEventListener('dragleave',()=>drop.classList.remove('over'));
drop.addEventListener('drop',e=>{e.preventDefault();drop.classList.remove('over');handleFile(e.dataTransfer.files[0]);});

async function handleFile(f){
  if(!f||!f.name.endsWith('.txt')){alert('.txt dosyası seçin');return;}
  const fd=new FormData();fd.append('file',f);
  const r=await fetch('/api/upload',{method:'POST',body:fd});
  const d=await r.json();
  msgs=d.lines;
  showMsgs(msgs,f.name,msgs.length+' mesaj kaydedildi ✅');
  saveUserConfig();
  btn();
}

function showMsgs(lines, filename, label){
  const fok=document.getElementById('fok');
  fok.style.display='block';
  fok.textContent='📄 '+filename+' — '+label;
  const pb=document.getElementById('pbody');pb.innerHTML='';
  lines.forEach((m,i)=>{
    const tr=document.createElement('tr');
    tr.innerHTML='<td class="n">'+(i+1)+'</td><td>'+esc(m)+'</td>';
    pb.appendChild(tr);
  });
  document.getElementById('prev').style.display=lines.length?'block':'none';
}

// ── Prefix / mention ──────────────────────────────────────────────────────────
function updatePrefix(){
  const num  = document.getElementById('mentionNum').value.trim();
  const pre  = document.getElementById('prefixTxt').value.trim();
  const bp   = document.getElementById('badge-prev');
  const pl   = document.getElementById('preview-line');
  bp.style.display = num ? 'inline-block' : 'none';
  bp.textContent   = num ? '@'+num : '';
  const parts = [];
  if(pre) parts.push(pre);
  if(num) parts.push('@'+num);
  parts.push('<mesaj>');
  pl.textContent = 'Önizleme: '+parts.join(' ');
}

// ── Save user config ──────────────────────────────────────────────────────────
function saveUserConfig(){
  fetch('/api/config',{
    method:'POST',
    headers:{'Content-Type':'application/json'},
    body: JSON.stringify({
      targetId:   document.getElementById('tid').value.trim(),
      delay:      parseInt(document.getElementById('delay').value)||2200,
      typingMs:   parseInt(document.getElementById('typingMs').value)||1200,
      mentionNum: document.getElementById('mentionNum').value.trim(),
      prefix:     document.getElementById('prefixTxt').value.trim()
    })
  }).catch(()=>{});
}

// ── Chats ─────────────────────────────────────────────────────────────────────
function loadChats(){
  document.getElementById('chats').innerHTML='<div class="empty">⏳ Yükleniyor…</div>';
  socket.emit('get_chats');
}
function filterType(t){
  typeFilter=t;
  ['all','grp','dm'].forEach(x=>{
    document.getElementById('ft-'+x).style.background=x===t.replace('group','grp')?'#25d366':'#222';
    document.getElementById('ft-'+x).style.color=x===t.replace('group','grp')?'#000':'#aaa';
  });
  // fix id mismatch
  document.getElementById('ft-all').style.background=t==='all'?'#25d366':'#222';
  document.getElementById('ft-all').style.color=t==='all'?'#000':'#aaa';
  document.getElementById('ft-grp').style.background=t==='group'?'#25d366':'#222';
  document.getElementById('ft-grp').style.color=t==='group'?'#000':'#aaa';
  document.getElementById('ft-dm').style.background=t==='dm'?'#25d366':'#222';
  document.getElementById('ft-dm').style.color=t==='dm'?'#000':'#aaa';
  renderChats(filtered());
}
function filterChats(){ renderChats(filtered()); }
function filtered(){
  const q=document.getElementById('csearch').value.trim().toLowerCase();
  return allChats.filter(c=>{
    if(typeFilter==='group' && !c.isGroup) return false;
    if(typeFilter==='dm'    &&  c.isGroup) return false;
    if(q && !c.name.toLowerCase().includes(q) && !c.id.includes(q)) return false;
    return true;
  });
}
function renderChats(list){
  const c=document.getElementById('chats');
  if(!list||!list.length){c.innerHTML='<div class="empty">Sohbet yok</div>';return;}
  c.innerHTML='';
  list.forEach(ch=>{
    const d=document.createElement('div');d.className='ci';
    const bc=ch.isGroup?'badge g':'badge dm';
    const bl=ch.isGroup?'G':'DM';
    d.innerHTML='<span class="'+bc+'">'+bl+'</span><span class="cn">'+esc(ch.name)+'</span>'+(ch.unread?'<span class="unr">'+ch.unread+'</span>':'');
    d.title=ch.id;
    d.addEventListener('click',()=>{
      document.querySelectorAll('.ci').forEach(x=>x.classList.remove('sel'));
      d.classList.add('sel');
      document.getElementById('tid').value=ch.id;
      saveUserConfig();
    });
    c.appendChild(d);
  });
}

// ── Spam ──────────────────────────────────────────────────────────────────────
document.getElementById('bgo').addEventListener('click',async()=>{
  const tid      = document.getElementById('tid').value.trim();
  const delay    = parseInt(document.getElementById('delay').value)||2200;
  const typingMs = parseInt(document.getElementById('typingMs').value)||1200;
  const mentionNum=document.getElementById('mentionNum').value.trim();
  const prefix   = document.getElementById('prefixTxt').value.trim();
  if(!tid){alert('Hedef ID girin');return;}
  if(!msgs.length){alert('.txt dosyası yükleyin');return;}
  if(!ready){alert('WhatsApp bağlı değil');return;}
  saveUserConfig();
  const r=await fetch('/api/start',{
    method:'POST',
    headers:{'Content-Type':'application/json'},
    body:JSON.stringify({tid,messages:msgs,delay,typingMs,mentionNum,prefix})
  });
  const d=await r.json();
  if(d.ok){running=true;btn();document.getElementById('pulse').style.display='block';}
  else alert(d.error);
});
document.getElementById('bstop').addEventListener('click',async()=>{
  await fetch('/api/stop',{method:'POST'});
  running=false;btn();
  document.getElementById('pulse').style.display='none';
  document.getElementById('tbar').classList.remove('show');
});
function btn(){
  document.getElementById('bgo').disabled=!(ready&&msgs.length&&!running);
  document.getElementById('bstop').disabled=!running;
}

// ── Log ───────────────────────────────────────────────────────────────────────
function uc(){document.getElementById('lcnt').textContent=lc+' kayıt';}
function addRow(e){document.getElementById('lbody').appendChild(mkRow(e));}
function mkRow(e){
  const tr=document.createElement('tr');
  const sc=e.status==='received'?'rcv':e.status==='typing'?'typing-s':e.status&&e.status.startsWith('error')?'err':'sent';
  tr.innerHTML='<td class="tc">'+esc(e.time)+'</td><td class="tg" title="'+esc(e.target)+'">'+esc(sid(e.target))+'</td><td>'+esc(e.message)+'</td><td class="'+sc+'">'+esc(e.status)+'</td>';
  return tr;
}
function sid(s){return String(s||'').replace(/@[cg]\.us/,'');}
function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}
</script>
</body>
</html>`;

// ── API Routes ────────────────────────────────────────────────────────────────

app.get('/', (_, res) => res.send(HTML));

// Return persisted messages + config
app.get('/api/data', (_, res) => {
  res.json({ messages: savedMessages, config: savedConfig });
});

// Save config
app.post('/api/config', (req, res) => {
  savedConfig = { ...savedConfig, ...req.body };
  saveConfig(savedConfig);
  res.json({ ok: true });
});

// Upload txt → persist
app.post('/api/upload', upload.single('file'), (req, res) => {
  if (!req.file) return res.status(400).json({ error: 'Dosya yok' });
  const lines = req.file.buffer.toString('utf-8')
    .split('\n').map(l => l.trim()).filter(Boolean);
  savedMessages = lines;
  saveMessages(lines);
  res.json({ lines, count: lines.length });
});

// Start spam
app.post('/api/start', async (req, res) => {
  const { tid, messages, delay, typingMs, mentionNum, prefix } = req.body;
  if (!isReady)          return res.json({ ok: false, error: 'WhatsApp bağlı değil' });
  if (!tid)              return res.json({ ok: false, error: 'Hedef ID eksik' });
  if (!messages?.length) return res.json({ ok: false, error: 'Mesaj listesi boş' });
  if (spamRunning)       return res.json({ ok: false, error: 'Zaten çalışıyor' });

  spamRunning = true;
  abortCtrl   = new AbortController();
  const sig   = abortCtrl.signal;
  const waitMs = Math.max(500,  parseInt(delay)    || 2200);
  const typeMs = Math.max(0,    parseInt(typingMs) || 1200);

  res.json({ ok: true });

  (async () => {
    let i = 0;
    let chat = null;
    let mentionContact = null;

    try { chat = await client.getChatById(tid); } catch (_) {}

    // Pre-fetch mention contact once
    if (mentionNum) {
      const mId = mentionNum.replace(/\D/g, '') + '@c.us';
      try { mentionContact = await client.getContactById(mId); } catch (_) {}
    }

    while (spamRunning && !sig.aborted) {
      const rawMsg = messages[i % messages.length]; i++;

      // Build final message text with prefix + mention
      const parts = [];
      if (prefix)     parts.push(prefix);
      if (mentionNum) parts.push('@' + mentionNum.replace(/\D/g, ''));
      parts.push(rawMsg);
      const finalMsg = parts.join(' ');

      // ── Typing effect ──────────────────────────────────────────────────────
      if (typeMs > 0 && chat) {
        try {
          await chat.sendStateTyping();
          io.emit('typing_state', { active: true, target: tid });
          logEntry({ time: now(), target: tid, message: '✍️ ' + finalMsg, status: 'typing' });
          await abortableSleep(typeMs, sig);
          await chat.clearState();
          io.emit('typing_state', { active: false, target: tid });
        } catch (_) {
          io.emit('typing_state', { active: false, target: tid });
        }
      }

      if (sig.aborted || !spamRunning) break;

      // ── Send message ───────────────────────────────────────────────────────
      let status = 'sent';
      try {
        const opts = mentionContact ? { mentions: [mentionContact] } : {};
        await client.sendMessage(tid, finalMsg, opts);
      } catch (e) {
        status = 'error: ' + e.message;
      }
      logEntry({ time: now(), target: tid, message: finalMsg, status });

      // ── Wait ───────────────────────────────────────────────────────────────
      await abortableSleep(waitMs, sig);
    }

    if (chat) { try { await chat.clearState(); } catch (_) {} }
    spamRunning = false;
    io.emit('spam_stopped');
    io.emit('typing_state', { active: false, target: tid });
  })();
});

// Stop spam
app.post('/api/stop', (_, res) => {
  if (abortCtrl) abortCtrl.abort();
  spamRunning = false;
  res.json({ ok: true });
});

// ── Helpers ───────────────────────────────────────────────────────────────────
function now() { return new Date().toLocaleTimeString('tr-TR'); }

function abortableSleep(ms, sig) {
  return new Promise(r => {
    const t = setTimeout(r, ms);
    sig.addEventListener('abort', () => { clearTimeout(t); r(); });
  });
}

// ── Socket ────────────────────────────────────────────────────────────────────
io.on('connection', async socket => {
  socket.emit('ready',  isReady);
  socket.emit('status', {
    connected: isReady,
    message:   isReady ? 'Bağlı' : 'QR Kod bekleniyor…'
  });
  socket.emit('full_log', msgLog);

  // Send cached chats immediately
  if (cachedChats.length) socket.emit('chats', cachedChats);

  socket.on('get_chats', async () => {
    await fetchAndBroadcastChats();
  });
});

// ── WhatsApp ──────────────────────────────────────────────────────────────────
function startClient() {
  const executablePath = process.env.PUPPETEER_EXECUTABLE_PATH || undefined;

  client = new Client({
    authStrategy: new LocalAuth({ dataPath: path.join(__dirname, 'session') }),
    puppeteer: {
      headless: true,
      executablePath,
      args: [
        '--no-sandbox', '--disable-setuid-sandbox',
        '--disable-dev-shm-usage', '--disable-accelerated-2d-canvas',
        '--no-first-run', '--no-zygote', '--single-process',
        '--disable-gpu', '--disable-extensions',
        '--disable-background-networking', '--mute-audio'
      ]
    }
  });

  client.on('qr', async qr => {
    try {
      const url = await qrcode.toDataURL(qr, { width: 300, margin: 2 });
      io.emit('qr', url);
      io.emit('status', { connected: false, message: 'QR hazır — okutun' });
    } catch (_) {}
  });

  client.on('authenticated', () =>
    io.emit('status', { connected: false, message: 'Kimlik doğrulandı, yükleniyor…' }));

  client.on('ready', async () => {
    isReady = true;
    io.emit('ready', true);
    const info = client.info;
    io.emit('status', {
      connected: true,
      message: 'Bağlandı: ' + info.pushname + ' (' + info.wid.user + ')'
    });

    // Fetch chats immediately + retry after 5s (WhatsApp sometimes needs a moment)
    await fetchAndBroadcastChats();
    setTimeout(fetchAndBroadcastChats, 5000);
  });

  client.on('auth_failure', () => {
    isReady = false;
    io.emit('ready', false);
    io.emit('status', { connected: false, message: 'Kimlik hatası — sayfayı yenileyin' });
  });

  client.on('disconnected', () => {
    isReady = false;
    cachedChats = [];
    io.emit('ready',  false);
    io.emit('status', { connected: false, message: 'Bağlantı kesildi' });
  });

  client.on('message', msg => {
    logEntry({
      time:    now(),
      target:  msg.from,
      message: '[GELEN] ' + msg.body,
      status:  'received'
    });
  });

  client.initialize();
}

// ── Boot ──────────────────────────────────────────────────────────────────────
server.listen(PORT, () => {
  console.log('Server: http://localhost:' + PORT);
  startClient();
});
