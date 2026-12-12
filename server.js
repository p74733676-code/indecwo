'use strict';
const http=require('http'),fs=require('fs'),path=require('path'),zlib=require('zlib'),{WebSocketServer}=require('ws');
const PORT=process.env.PORT||3000,TOKEN=process.env.BOT_TOKEN;
const PUB=(process.env.PUBLIC_URL||process.env.RENDER_EXTERNAL_URL||'').replace(/\/+$/,'');
const NMAPS=8,HARD=200,QSEC=+process.env.QSEC||40,QMAX=32,GRACE=60000,LOGMAX=150000;

/* ---------- statik fayl (xotirada keshlanadi, gzip) ---------- */
const HTML_PATH=path.join(__dirname,'public','index.html');
let html=fs.readFileSync(HTML_PATH),gz=zlib.gzipSync(html);
const srv=http.createServer((q,s)=>{
  if(q.url==='/healthz')return s.end('ok');
  const h={'content-type':'text/html; charset=utf-8','cache-control':'no-cache','x-content-type-options':'nosniff'};
  if(/gzip/.test(q.headers['accept-encoding']||'')){h['content-encoding']='gzip';s.writeHead(200,h);return s.end(gz)}
  s.writeHead(200,h);s.end(html);
});
const wss=new WebSocketServer({server:srv,maxPayload:4096,perMessageDeflate:false});

/* ---------- yordamchilar ---------- */
const rooms=new Map();let rid=100000,quick=null;
const now=()=>Date.now();
const clean=s=>String(s||'').replace(/[<>&"'`\\]/g,'').trim().slice(0,14)||'Oyinchi';
const cTok=s=>String(s||'').replace(/[^\w-]/g,'').slice(0,40);
const send=(w,o)=>{if(w&&w.readyState===1)try{w.send(typeof o==='string'?o:JSON.stringify(o))}catch(e){}};
const ri=(v,a,b,d)=>{v=Math.floor(+v);if(!isFinite(v))v=d;return Math.max(a,Math.min(b,v))};
const OK=new Set('a city farm fac port mil air nuke def sam ship air2 nk po pa bk sp'.split(' '));
/* foydalanuvchi buyrug'ini tekshirish: faqat ma'lum tur va butun sonlar */
function sane(c){
  if(!c||typeof c!=='object'||!OK.has(c.t))return;
  const o={t:c.t};
  if(c.j!==undefined){const j=+c.j;if(!Number.isInteger(j)||j<0||j>4000000)return;o.j=j}
  for(const k of['to','f']){if(c[k]!==undefined){const v=+c[k];if(!Number.isInteger(v)||v<0||v>65535)return;o[k]=v}}
  if(c.pc!==undefined)o.pc=ri(c.pc,1,100,50);
  if(c.ok!==undefined)o.ok=c.ok?1:0;
  const needJ=!['po','pa','bk'].includes(o.t);
  if(needJ&&o.j===undefined)return;
  if(['po','bk'].includes(o.t)&&!o.to)return;
  if(o.t==='pa'&&!o.f)return;
  return o;
}
const open=()=>[...rooms.values()].filter(r=>!r.on&&!r.auto);
const listMsg=()=>JSON.stringify({k:'rooms',r:open().map(r=>({id:r.id,name:r.name,n:r.pl.length,max:r.max,mp:r.mp}))});
let plT=0;
function pushList(){if(plT)return;plT=setTimeout(()=>{plT=0;const m=listMsg();wss.clients.forEach(w=>{if(!w.room)send(w,m)})},250)}
function pushRoom(r){
  const names=r.pl.map(x=>x.nm),left=r.t0?Math.max(0,r.t0-now()):0;
  const hi=r.pl.indexOf(r.host);
  r.pl.forEach((w,i)=>send(w,{k:'room',id:r.id,name:r.name,pl:names,you:i,hi,host:r.host===w?1:0,max:r.max,auto:r.auto?1:0,left,nb:r.nb,mp:r.mp,df:r.df}));
}

/* ---------- xona hayoti ---------- */
function begin(r){
  if(r.on||!r.pl.length)return;
  r.on=1;r.q=[];r.log=[];r.logN=0;r.tk=0;r.lastLive=now();
  if(quick===r)quick=null;
  r.seed=r.seed||((Math.random()*2147483647)|0)||1;
  r.nbf=r.auto?20+((Math.random()*40)|0):r.nb;
  r.mpf=r.mp<0?((Math.random()*NMAPS)|0):r.mp;
  r.slots=r.pl.map((w,i)=>({tok:w.tok,w,idx:i,nm:w.nm,gt:0,bot:0,dead:0}));
  r.slots.forEach(s=>{s.w.idx=s.idx;s.w.slot=s});
  const names=r.slots.map(s=>s.nm);
  r.slots.forEach(s=>send(s.w,{k:'go',seed:r.seed,nb:r.nbf,mp:r.mpf,df:r.df,pl:names,you:s.idx}));
  r.pl=[];pushList();
}
function join(r,w,nm,tok){
  if(w.room||r.on)return send(w,{k:'err',m:"O'yin allaqachon boshlangan"});
  if(r.pl.length>=(r.max||HARD))return send(w,{k:'err',m:"Xona to'lgan"});
  w.nm=clean(nm);w.tok=cTok(tok)||Math.random().toString(36).slice(2);w.room=r;r.pl.push(w);
  if(!r.host)r.host=w;
  if(r.auto&&r.pl.length>=QMAX)return begin(r);
  pushRoom(r);pushList();
}
function leave(w,explicit){
  const r=w.room;if(!r)return;w.room=null;
  if(!r.on){
    r.pl=r.pl.filter(x=>x!==w);
    if(!r.pl.length){rooms.delete(r.id);if(quick===r)quick=null}
    else{if(r.host===w)r.host=r.pl[0];pushRoom(r)}
    return pushList();
  }
  const s=w.slot;if(!s||s.w!==w)return;
  s.w=null;
  if(explicit){s.dead=1;r.q.push([0,{t:'bot',p:s.idx+1}])}
  else s.gt=setTimeout(()=>{if(!s.w&&!s.dead){s.bot=1;r.q.push([0,{t:'bot',p:s.idx+1}])}},GRACE);
}
const TE='{"k":"t"}';
function tickRoom(r){
  r.tk++;
  let m=TE;
  if(r.q.length){
    if(!r.nolog){r.log.push([r.tk,r.q]);r.logN+=r.q.length;if(r.logN>LOGMAX)r.nolog=1}
    m=JSON.stringify({k:'t',c:r.q});r.q=[];
  }
  let live=0;
  for(const s of r.slots)if(s.w&&s.w.readyState===1){live++;s.w.cn=0;s.w.send(m)}
  if(live)r.lastLive=now();else if(now()-r.lastLive>120000){r.slots.forEach(s=>clearTimeout(s.gt));rooms.delete(r.id)}
}
setInterval(()=>{
  const t=now();
  for(const r of rooms.values()){
    if(r.on)tickRoom(r);else if(r.t0&&t>=r.t0)begin(r);
  }
},100);
setInterval(()=>{wss.clients.forEach(w=>{if(w.al===false)return w.terminate();w.al=false;try{w.ping()}catch(e){}})},25000);

wss.on('connection',w=>{
  w.al=true;w.tb=40;w.tl=now();
  w.on('pong',()=>{w.al=true});
  w.on('error',()=>{});
  w.on('message',(d,bin)=>{
    if(bin)return;
    const t=now();w.tb=Math.min(40,w.tb+(t-w.tl)/1000*25);w.tl=t;if(w.tb<1)return;w.tb--;
    let m;try{m=JSON.parse(d)}catch(e){return}
    if(!m||typeof m!=='object')return;
    switch(m.k){
      case'list':return send(w,listMsg());
      case'create':{
        if(w.room)return;
        const mx=+m.max,r={id:String(rid++),name:clean(m.nm)+' xonasi',max:mx>=2?Math.min(HARD,mx|0):0,
          nb:ri(m.nb,0,500,30),mp:ri(m.mp,-1,NMAPS-1,-1),df:ri(m.df,0,2,1),seed:ri(m.seed,0,2147483646,0),pl:[],auto:0,host:null};
        rooms.set(r.id,r);return join(r,w,m.nm,m.tok);
      }
      case'quick':{
        if(w.room)return;
        let r=quick&&!quick.on?quick:null;
        if(!r){r={id:String(rid++),name:"Tezkor o'yin",max:QMAX,nb:0,mp:-1,df:1,seed:0,pl:[],auto:1,host:null,t0:now()+QSEC*1000};rooms.set(r.id,r);quick=r}
        return join(r,w,m.nm,m.tok);
      }
      case'join':{const r=rooms.get(String(m.id));if(r&&!r.auto)join(r,w,m.nm,m.tok);else send(w,{k:'err',m:'Xona topilmadi'});return}
      case'start':{const r=w.room;if(r&&!r.on&&!r.auto&&r.host===w)begin(r);return}
      case'leave':return leave(w,true);
      case'rejoin':{
        const tok=cTok(m.tok);let f;
        if(tok)for(const r of rooms.values()){if(!r.on)continue;const s=r.slots.find(s=>s.tok===tok&&!s.dead);if(s){f=[r,s];break}}
        if(!f||f[0].nolog)return send(w,{k:'err',c:'norejoin',m:"Qayta ulanib bo'lmadi: o'yin tugagan yoki siz chiqarilgansiz"});
        const[r,s]=f;
        if(s.w&&s.w!==w){const o=s.w;s.w=null;o.room=null;try{o.close()}catch(e){}}
        clearTimeout(s.gt);s.w=w;w.room=r;w.idx=s.idx;w.nm=s.nm;w.slot=s;w.tok=tok;w.cn=0;
        if(s.bot){s.bot=0;r.q.push([0,{t:'hum',p:s.idx+1}])}
        return send(w,{k:'go',seed:r.seed,nb:r.nbf,mp:r.mpf,df:r.df,pl:r.slots.map(x=>x.nm),you:s.idx,rj:1,tn:r.tk,lg:r.log});
      }
      case'c':{
        const r=w.room,s=w.slot,c=sane(m.c);
        if(!r||!r.on||!c||!s||s.w!==w||(w.cn|0)>=8||r.q.length>4000)return;
        w.cn=(w.cn|0)+1;r.q.push([w.idx+1,c]);return;
      }
    }
  });
  w.on('close',()=>leave(w,false));
});
srv.listen(PORT,()=>console.log('Server :'+PORT));
process.on('uncaughtException',e=>console.error('uncaught',e));
process.on('unhandledRejection',e=>console.error('unhandled',e));

/* ---------- Telegram bot (long polling) ---------- */
async function api(m,b){try{return await(await fetch(`https://api.telegram.org/bot${TOKEN}/${m}`,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(b||{})})).json()}catch(e){return{}}}
async function poll(){
  await api('deleteWebhook');
  if(PUB)await api('setChatMenuButton',{menu_button:{type:'web_app',text:'🎮 O‘ynash',web_app:{url:PUB}}});
  let off=0;
  for(;;){
    const r=await api('getUpdates',{offset:off,timeout:50,allowed_updates:['message']});
    for(const u of r.result||[]){
      off=u.update_id+1;const m=u.message;
      if(m&&m.chat)api('sendMessage',{chat_id:m.chat.id,text:'🌍 World Conquest\n\nDavlatingni boshqar, iqtisodni rivojlantir, tinchlik tuz yoki urush qil. Do‘stlaring bilan Multiplayer’da o‘yna!',reply_markup:{inline_keyboard:[[{text:'🎮 O‘ynash',web_app:{url:PUB}}]]}});
    }
    if(!r.ok)await new Promise(x=>setTimeout(x,3000));
  }
}
if(TOKEN&&PUB)poll();else console.log("BOT_TOKEN yoki PUBLIC_URL yo'q: bot o'chiq, faqat web-server ishlaydi");
if(PUB)setInterval(()=>fetch(PUB+'/healthz').catch(()=>{}),600000);
