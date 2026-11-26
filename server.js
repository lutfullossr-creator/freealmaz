/* FreeAlmaz server — Node 18+, paketsiz (npm install kerak emas)
   Ishga tushirish:
     BOT_TOKEN=123:ABC BASE_URL=https://sizning-domen.uz CHANNEL=@kanal node server.js
   Bepul hostda (Render) baza yo'qolmasligi uchun Upstash Redis ulang: UPSTASH_URL va UPSTASH_TOKEN (kartasiz, bepul)
   Lokal sinash (Telegramsiz):  DEV=1 node server.js  ->  http://localhost:3000
   index.html shu papkada bo'lsin. Admin botga bir marta /start bosishi shart. */
const http=require("http"),fs=require("fs"),path=require("path"),crypto=require("crypto");
const E=process.env,TOKEN=E.BOT_TOKEN||"",ADMIN=+(E.ADMIN_ID||7692226666),PORT=+(E.PORT||3000);
const BASE=(E.BASE_URL||"").replace(/\/$/,""),CH=E.CHANNEL||"",DEV=E.DEV==="1";let BOT=E.BOT_USERNAME||"";
const FFU=E.FF_API_URL||"",FFK=E.FF_API_KEY||"",FFS=E.FF_STRICT==="1",SUBTTL=6*3600e3; // FF_API_URL: ...{id}... bo'lgan manzil
const TGB=E.TG_API||"https://api.telegram.org",UP=(E.UPSTASH_URL||"").replace(/\/$/,""),UT=E.UPSTASH_TOKEN||"",WH=crypto.createHash("sha256").update(TOKEN||"x").digest("hex").slice(0,24),DEVOK=DEV&&(!TOKEN||!!E.TG_API),WS=crypto.createHash("sha256").update(TOKEN+"/wh").digest("hex").slice(0,32);

const CFG={REF:22,MIN_REFS:15,MIN:[110,220,583],DAYS:[5,10,15,20,30,40,100],SPIN:[1,2,3,5,10,15,25,50],W:[30,25,20,10,7,5,2,1],SPIN_CD:6*3600e3,WELCOME:10,REF_TASKS:3,
  TASKS:[...(CH?[{id:"ch",t:"Kanalga a'zo bo'ling",r:10,url:"https://t.me/"+CH.replace("@",""),chat:CH}]:[]),
    {id:"sh",t:"Botni do'stga yuboring",r:5,share:1},
    {id:"r3",t:"3 ta do'st taklif qiling",r:15,ref:3},
    {id:"r10",t:"10 ta do'st taklif qiling",r:50,ref:10}]};

/* ===== BAZA: Upstash Redis (hostda) yoki db.json (lokal) ===== */
const DBF=path.join(__dirname,"db.json");let db={users:{},wd:{},n:0,tasks:[],tn:0,jr:{},req:[]},st,dT=false;const dU=new Set(),dW=new Set(),dJ=new Set();
const up=async(c,p="")=>{const r=await fetch(UP+p,{method:"POST",headers:{Authorization:"Bearer "+UT,"Content-Type":"application/json"},body:JSON.stringify(c),signal:AbortSignal.timeout(15000)});if(!r.ok)throw new Error("Upstash "+r.status);return r.json()};
const hall=async k=>{const a=(await up(["HGETALL",k])).result||[],o={};for(let i=0;i<a.length;i+=2)o[a[i]]=JSON.parse(a[i+1]);return o};
async function load(){
  try{if(UP){db.users=await hall("fa:u");db.wd=await hall("fa:w");db.jr=await hall("fa:j");db.n=+((await up(["GET","fa:n"])).result||0);const tk=(await up(["GET","fa:tasks"])).result;if(tk){const o=JSON.parse(tk);db.tasks=o.list||[];db.tn=o.n||0;db.cfg=o.cfg||{};db.pause=o.pause||0;db.log=o.log||[];db.req=o.req||[]}}else db=JSON.parse(fs.readFileSync(DBF,"utf8"))}
  catch(e){if(UP){console.error("Baza yuklanmadi:",e.message);process.exit(1)}}
  db.users=db.users||{};db.wd=db.wd||{};db.n=db.n||0;db.tasks=db.tasks||[];db.tn=db.tn||0;db.jr=db.jr||{};db.cfg=db.cfg||{};db.pause=db.pause||0;db.log=db.log||[];db.req=db.req||[];Object.assign(CFG,db.cfg);
  for(const u of Object.values(db.users)){u.tasks=u.tasks||{};u.hist=u.hist||[]}}
async function persist(){
  if(!UP){try{fs.writeFileSync(DBF+".tmp",JSON.stringify(db));fs.renameSync(DBF+".tmp",DBF)}catch(e){console.error("Saqlanmadi:",e.message)}return}
  const U=[...dU],W=[...dW],J=[...dJ],hT=dT;dU.clear();dW.clear();dJ.clear();dT=false;
  try{const c=[["SET","fa:n",String(db.n)]];if(hT)c.push(["SET","fa:tasks",JSON.stringify({n:db.tn,list:db.tasks,cfg:db.cfg,pause:db.pause,log:db.log,req:db.req})]);
    U.forEach(id=>db.users[id]&&c.push(["HSET","fa:u",String(id),JSON.stringify(db.users[id])]));
    W.forEach(id=>db.wd[id]&&c.push(["HSET","fa:w",id,JSON.stringify(db.wd[id])]));
    J.forEach(k=>c.push(["HSET","fa:j",k,"1"]));const rs=await up(c,"/pipeline"),bad=rs.find(x=>x.error);if(bad)throw new Error(bad.error)}
  catch(e){console.error("Saqlanmadi:",e.message);U.forEach(x=>dU.add(x));W.forEach(x=>dW.add(x));J.forEach(x=>dJ.add(x));if(hT)dT=true;setTimeout(save,5000)}}
const save=()=>{clearTimeout(st);st=setTimeout(persist,1000)};
const day=t=>Math.floor((t+5*36e5)/864e5); // UTC+5
const push=(u,t,txt,amt,x)=>{dU.add(u.id);u.hist.unshift({t,txt,amt,time:Date.now(),...x});u.hist.length=Math.min(u.hist.length,30)};
const pub=u=>({id:u.id,bal:u.bal,refs:u.refs,streak:u.streak,lastDay:u.lastDay,spinAt:u.spinAt,tasks:u.tasks,hist:u.hist,fl:(u.fl||[]).slice(-50).reverse().map(id=>{const f=db.users[id]||{};return{n:f.name||"",d:f.rdone?1:0,c:Math.min(f.tc||0,refNeed())}}),now:Date.now()});
const allTasks=()=>[...CFG.TASKS,...db.tasks];
const cnt=()=>allTasks().filter(k=>k.chat).length;
const refNeed=()=>Math.min(CFG.REF_TASKS,cnt());
const notify=(id,text)=>{if(TOKEN)tgApi("sendMessage",{chat_id:id,text})};
/* Do'st yetarli vazifa bajarsa, taklif qilgan odamga almaz beriladi */
function checkRef(u){if(!u.pend||u.rdone||(u.tc||0)<refNeed())return;u.rdone=1;dU.add(u.id);const R=db.users[u.by];if(!R)return;
  R.refs++;R.bal+=CFG.REF;push(R,"+","Do'st taklifi · "+(u.name||"do'st"),CFG.REF);
  notify(R.id,refNeed()>0?`Tabriklaymiz! Do'stingiz ${u.name||""} ${refNeed()} ta vazifani bajardi.\n+${CFG.REF} almaz qo'shildi.\nHisobingiz: ${R.bal} almaz`:`Tabriklaymiz! Do'stingiz ${u.name||""} referalingiz orqali kirdi.\n+${CFG.REF} almaz qo'shildi.\nHisobingiz: ${R.bal} almaz`)}
const pubCfg=()=>{const{W,TASKS:_,...r}=CFG;return{...r,REF_NEED:refNeed(),BOT,TASKS:allTasks().map(({chat,...k})=>({...k,cn:chat?1:0}))}};

/* ===== TELEGRAM ===== */
const tgApi=async(m,b,ms=10000)=>{const c=new AbortController(),t=setTimeout(()=>c.abort(),ms);try{const r=await fetch(`${TGB}/bot${TOKEN}/${m}`,{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(b),signal:c.signal});return await r.json()}catch(e){return{ok:false}}finally{clearTimeout(t)}};
const ready=(async()=>{await load();if(TOKEN){const me=await tgApi("getMe",{});if(me.ok)BOT=me.result.username}})();
function auth(req){
  const init=req.headers["x-init"];
  if(init&&TOKEN){const p=new URLSearchParams(init),h=p.get("hash");p.delete("hash");
    const str=[...p.entries()].sort(([a],[b])=>a<b?-1:1).map(([k,v])=>k+"="+v).join("\n");
    const key=crypto.createHmac("sha256","WebAppData").update(TOKEN).digest();
    {const x=Buffer.from(crypto.createHmac("sha256",key).update(str).digest("hex")),y=Buffer.from(String(h||""));if(x.length!==y.length||!crypto.timingSafeEqual(x,y))return null}
    if(Date.now()/1e3-(+p.get("auth_date")||0)>86400)return null;
    const u=JSON.parse(p.get("user")||"{}");if(!u.id)return null;
    return{id:u.id,name:u.first_name||u.username||"",sp:p.get("start_param")||"",ad:+p.get("auth_date")||0}}
  if(DEVOK&&req.headers["x-dev"])return{id:+req.headers["x-dev"],name:"Dev",sp:""};
  return null}
/* ===== Free Fire laqab (FF_API_URL orqali) ===== */
const NK=["nickname","nick","name","player_name","playerName","account_name","accountName","username","user_name"],ffCache=new Map();
function pickNick(j,d=0){if(!j||typeof j!=="object"||d>3)return"";for(const k of NK){const v=j[k];if(typeof v==="string"&&v.trim())return v}for(const v of Object.values(j)){if(v&&typeof v==="object"){const r=pickNick(v,d+1);if(r)return r}}return""}
async function ffLookup(id){if(!FFU)return{st:"off"};const c=ffCache.get(id);if(c&&Date.now()-c.t<6e5)return c.r;
  try{const r=await fetch(FFU.replace("{id}",encodeURIComponent(id)),{headers:FFK?{Authorization:"Bearer "+FFK,"X-API-Key":FFK}:{},signal:AbortSignal.timeout(8000)});
    if(r.status===404||r.status===400){const x={st:"nf"};ffCache.set(id,{t:Date.now(),r:x});return x}
    if(!r.ok)return{st:"err"};
    const nick=pickNick(await r.json()).replace(/[\u0000-\u001f\u007f<>]/g,"").trim().slice(0,40),x=nick?{st:"ok",nick}:{st:"nf"};
    ffCache.set(id,{t:Date.now(),r:x});if(ffCache.size>2000)ffCache.clear();return x}
  catch(e){return{st:"err"}}}
/* ===== Majburiy obuna ===== */
const warned={};const warnAdmin=k=>{if(!warned[k.id]||Date.now()-warned[k.id]>36e5){warned[k.id]=Date.now();notify(ADMIN,"Diqqat: \""+k.t+"\" kanalida a'zolikni tekshirib bo'lmadi. Bot kanalda admin ekanini tekshiring.")}};
async function isSub(u,k){if(db.jr[k.chat+":"+u.id])return true;const r=await tgApi("getChatMember",{chat_id:k.chat,user_id:u.id});
  if(!r.ok){warnAdmin(k);return null}const st=r.result.status;return["member","administrator","creator"].includes(st)||(st==="restricted"&&!!r.result.is_member)}
const gateList=u=>db.req.filter(k=>!(u.sub&&u.sub[k.id]>Date.now()));
async function subRefresh(u,a){if(a.id===ADMIN)return[];const now=Date.now(),out=[];
  for(const k of db.req){if(u.sub&&u.sub[k.id]>now)continue;const r=await isSub(u,k);
    if(r===true||r===null){(u.sub=u.sub||{})[k.id]=now+(r?SUBTTL:3e5);dU.add(u.id)}else out.push({id:k.id,t:k.t,url:k.url,priv:k.priv?1:0})}
  return out}
function user(a,ref,ng){if(db.pause&&a.id!==ADMIN)throw"Texnik ishlar, keyinroq kiring";let u=db.users[a.id],fresh=false;
  if(!u){fresh=true;u=db.users[a.id]={id:a.id,bal:CFG.WELCOME,refs:0,streak:0,lastDay:0,spinAt:0,tasks:{},hist:[],ff:"",by:0,t:Date.now()};
    push(u,"+","Xush kelibsiz",CFG.WELCOME);
    const rid=+String(a.sp||ref||"").replace(/^ref_/,""),R=db.users[rid];
    if(rid&&rid!==a.id&&R){u.by=rid;u.pend=1;(R.fl=R.fl||[]).push(a.id);dU.add(rid);if(refNeed()>0)notify(rid,`Sizning do'stingiz ${a.name||""} referalingiz orqali kirdi.\nU ${refNeed()} ta vazifani bajarsa, sizga +${CFG.REF} almaz beriladi.`)}}
  if(u.ban&&a.id!==ADMIN)throw"Akkaunt bloklangan";
  if(!ng&&a.id!==ADMIN&&gateList(u).length)throw"Majburiy obuna: avval kanallarga obuna bo'ling";
  u.name=a.name;if(fresh)checkRef(u);return[u,fresh]}

/* ===== REYTING va umumiy tarix (60 soniya keshlanadi) ===== */
let LB={t:0};const mask=x=>[...String(x||"O'yinchi").trim()].slice(0,2).join("")+"***";
function lbBuild(){const now=Date.now();if(LB.t&&now-LB.t<6e4)return LB;
  const W=Object.values(db.wd),wd={};for(const w of W)if(w.st!=="no")wd[w.uid]=(wd[w.uid]||0)+w.amt;
  const tot=u=>u.bal+(wd[u.id]||0),us=Object.values(db.users).filter(u=>!u.ban&&u.id!==ADMIN);
  const R=us.filter(u=>u.refs>0).sort((x,y)=>y.refs-x.refs||tot(y)-tot(x)),B=us.filter(u=>tot(u)>0).sort((x,y)=>tot(y)-tot(x)),rk=l=>{const m=new Map();l.forEach((u,i)=>m.set(u.id,i+1));return m};
  const feed=W.filter(w=>w.st!=="no").sort((x,y)=>y.time-x.time).slice(0,20).map(w=>({n:mask((db.users[w.uid]||{}).name),a:w.amt,st:w.st,t:w.time}));
  return LB={t:now,R,B,rr:rk(R),rb:rk(B),tot,feed}}
/* ===== API ===== */
const H={
  me:async(a,b)=>{const[u]=user(a,b.ref,true),gate=await subRefresh(u,a),fresh=!u.seen&&!gate.length;if(!gate.length)u.seen=1;checkRef(u);dU.add(u.id);save();return{cfg:pubCfg(),s:pub(u),fresh,admin:a.id===ADMIN,gate}},
  top:async a=>{const[u]=user(a),L=lbBuild(),nm=x=>[...String(x.name||"O'yinchi")].slice(0,16).join("");
    return{refs:L.R.slice(0,15).map(x=>({n:nm(x),v:x.refs,me:x.id===u.id?1:0})),bal:L.B.slice(0,15).map(x=>({n:nm(x),v:L.tot(x),me:x.id===u.id?1:0})),
      mine:{refs:L.rr.get(u.id)||0,bal:L.rb.get(u.id)||0,rv:u.refs,bv:L.tot(u)},feed:L.feed}},
  subchk:async a=>{const[u]=user(a,"",true),gate=await subRefresh(u,a),fresh=!u.seen&&!gate.length;if(!gate.length)u.seen=1;dU.add(u.id);save();return{gate,fresh,s:pub(u)}},
  claim:async a=>{const[u]=user(a),d=day(Date.now());if(u.lastDay===d)throw"Bugun olingan";
    if(u.lastDay&&u.lastDay!==d-1)u.streak=0;const c=u.streak%7,v=CFG.DAYS[c];
    u.streak++;u.lastDay=d;u.bal+=v;push(u,"+","Kunlik bonus · "+(c+1)+"-kun",v);save();return{v,day:c+1,s:pub(u)}},
  spin:async a=>{const[u]=user(a);if(Date.now()<u.spinAt+CFG.SPIN_CD)throw"Hali erta";
    let r=crypto.randomInt(100),i=0;for(;i<7;i++){if((r-=CFG.W[i])<0)break}
    const v=CFG.SPIN[i];u.spinAt=Date.now();u.bal+=v;push(u,"+","G'ildirak",v);save();return{i,v,s:pub(u)}},
  task:async(a,b)=>{const[u]=user(a),k=allTasks().find(x=>x.id===b.id);if(!k)throw"Vazifa yo'q";if(u.tasks[k.id])throw"Bajarilgan";
    if(k.ref&&u.refs<k.ref)throw u.refs+" / "+k.ref+" do'st";
    u.tasks[k.id]=1;
    if(k.chat&&!db.jr[k.chat+":"+u.id]){const r=await tgApi("getChatMember",{chat_id:k.chat,user_id:u.id});
      if(!r.ok){delete u.tasks[k.id];dU.add(u.id);warnAdmin(k);throw"Tekshirib bo'lmadi, keyinroq urining"}
      if(!["member","administrator","creator"].includes(r.result.status)){delete u.tasks[k.id];dU.add(u.id);throw k.priv?"Avval kanalga qo'shilish so'rovini yuboring":"Avval kanalga a'zo bo'ling"}}
    u.bal+=k.r;push(u,"+",k.t,k.r);if(k.chat){u.tc=(u.tc||0)+1;checkRef(u)}save();return{v:k.r,s:pub(u)}},
  ffcheck:async(a,b)=>{const[u]=user(a),ff=String(b.ff||"").trim();if(!/^\d{6,14}$/.test(ff))throw"Free Fire ID noto'g'ri (6-14 raqam)";
    if(limited("ff:"+u.id,10,60000))throw"Juda ko'p urinish, 1 daqiqa kuting";
    const r=await ffLookup(ff);if(r.st==="nf")throw"Bu ID topilmadi. Tekshirib qayta kiriting";
    if(r.st==="err"&&FFS)throw"Tekshirish xizmati ishlamayapti, keyinroq urining";
    u.ffc={id:ff,nick:r.nick||"",st:r.st,t:Date.now()};dU.add(u.id);save();return{nick:r.nick||"",st:r.st}},
  withdraw:async(a,b)=>{const[u]=user(a),m=+b.amount,ff=String(b.ff||"").trim();
    if(!/^\d{6,14}$/.test(ff))throw"Free Fire ID noto'g'ri";if(!CFG.MIN.includes(m))throw"Miqdor noto'g'ri";
    const fc=u.ffc;if(!fc||fc.id!==ff||Date.now()-fc.t>9e5)throw"Avval ID ni tekshiring";
    if(u.refs<CFG.MIN_REFS)throw"Yana "+(CFG.MIN_REFS-u.refs)+" do'st kerak";if(u.bal<m)throw"Almaz yetarli emas";
    if(Object.values(db.wd).some(w=>w.uid===u.id&&w.st==="wait"))throw"Oldingi so'rov kutilmoqda";
    const n=++db.n,id="w"+n;db.wd[id]={id,uid:u.id,ff,amt:m,st:"wait",time:Date.now(),nick:fc.nick,vr:fc.st==="ok"?1:0};
    u.bal-=m;u.ff=ff;push(u,"-","Yechish · ID "+ff+(fc.nick?" ("+fc.nick+")":""),m,{id,st:"wait"});
    const sm=TOKEN?(await tgApi("sendMessage",{chat_id:ADMIN,text:`So'rov #${n}\n\nFoydalanuvchi: ${u.name||"-"} (${u.id})\nFree Fire ID: ${ff}\nLaqab: ${fc.nick?fc.nick+(fc.st==="ok"?" (tasdiqlangan)":""):"tekshirilmagan"}\nMiqdor: ${m} almaz\nDo'stlar: ${u.refs}`,
      reply_markup:{inline_keyboard:[[{text:"Tasdiqlash",callback_data:"wd:ok:"+id},{text:"Rad etish",callback_data:"wd:no:"+id}]]}})):{ok:DEVOK},ok=sm.ok;
    if(!ok){delete db.wd[id];u.bal+=m;u.hist=u.hist.filter(h=>h.id!==id);dU.add(u.id);throw"Server xatosi, keyinroq urining"}
    u.ffc=null;if(sm.result)db.wd[id].mid=sm.result.message_id;dU.add(u.id);dW.add(id);save();return{s:pub(u)}},

  /* ===== ADMIN ===== */
  adm:async a=>{A(a,true);if(!pinOK())return{locked:true};const us=Object.values(db.users),W=Object.values(db.wd),d1=Date.now()-864e5;
    return{pin:PIN?1:0,tasks:db.tasks,req:db.req,ffapi:FFU?1:0,cnt:cnt(),pause:db.pause,cfg:{REF:CFG.REF,MIN_REFS:CFG.MIN_REFS,WELCOME:CFG.WELCOME,MIN:CFG.MIN,DAYS:CFG.DAYS},top:[...us].sort((x,y)=>y.refs-x.refs).slice(0,5).map(u=>({id:u.id,n:u.name,refs:u.refs})),done:W.filter(w=>w.st!=="wait").sort((x,y)=>y.time-x.time).slice(0,8).map(w=>({st:w.st,amt:w.amt,ff:w.ff,n:(db.users[w.uid]||{}).name||""})),log:db.log.slice(0,12),users:us.length,fresh:us.filter(u=>u.t>d1).length,banned:us.filter(u=>u.ban).length,bal:us.reduce((x,u)=>x+u.bal,0),paid:W.filter(w=>w.st==="ok").reduce((x,w)=>x+w.amt,0),
      wd:W.filter(w=>w.st==="wait").map(w=>{const u=db.users[w.uid]||{};return{id:w.id,ff:w.ff,amt:w.amt,time:w.time,uid:w.uid,name:u.name||"",refs:u.refs||0,nick:w.nick||"",vr:w.vr||0}})}},
  adm_wd:async(a,b)=>{A(a);const w=resolveWd(b.id,!!b.ok);logA((b.ok?"Tasdiqlandi":"Rad etildi")+": "+w.amt+" almaz, ID "+w.ff);if(w.mid&&TOKEN)tgApi("editMessageReplyMarkup",{chat_id:ADMIN,message_id:w.mid,reply_markup:{inline_keyboard:[]}});return{ok:1}},
  adm_user:async(a,b)=>{A(a);const u=db.users[+b.id];if(!u)throw"Topilmadi";return{id:u.id,name:u.name,bal:u.bal,refs:u.refs,by:u.by,ban:!!u.ban,ff:u.ff,hist:u.hist.slice(0,6)}},
  adm_give:async(a,b)=>{A(a);const u=db.users[+b.id],n=Math.trunc(+b.amount);if(!u||!n)throw"Noto'g'ri";if(u.bal+n<0)throw"Balans manfiy bo'ladi";
    u.bal+=n;push(u,n>0?"+":"-","Admin",Math.abs(n));logA("Almaz "+(n>0?"+":"")+n+": ID "+u.id,1);save();return{bal:u.bal}},
  adm_ban:async(a,b)=>{A(a);const u=db.users[+b.id];if(!u)throw"Topilmadi";u.ban=b.on?1:0;dU.add(u.id);logA((u.ban?"Bloklandi":"Blokdan chiqarildi")+": ID "+u.id,1);save();return{ban:!!u.ban}},
  adm_cast:async(a,b)=>{A(a);const text=String(b.text||"").trim().slice(0,1000);if(!text)throw"Matn yo'q";const ids=Object.keys(db.users);logA("Xabar: "+ids.length+" kishiga",1);
    (async()=>{for(const id of ids){const r=await tgApi("sendMessage",{chat_id:id,text});if(r&&r.error_code===429)await new Promise(z=>setTimeout(z,((r.parameters&&r.parameters.retry_after)||1)*1000));await new Promise(z=>setTimeout(z,50))}})();return{n:ids.length}},
  adm_unlock:async(a,b)=>{A(a,true);if(!PIN)return{ok:1};if(Date.now()<adm.lock)throw"Juda ko'p urinish. "+Math.ceil((adm.lock-Date.now())/6e4)+" daqiqadan keyin urining";
    if(!crypto.timingSafeEqual(sha(b.pin||""),sha(PIN))){if(++adm.fails>=5){adm.lock=Date.now()+9e5;adm.fails=0;notify(ADMIN,"Diqqat: admin PIN 5 marta noto'g'ri kiritildi. Panel 15 daqiqaga bloklandi.")}throw"PIN noto'g'ri"}
    adm.fails=0;adm.until=Date.now()+18e5;logA("Admin panel ochildi");save();return{ok:1}},
  adm_lock:async a=>{A(a,true);adm.until=0;return{ok:1}},
  adm_refs:async(a,b)=>{A(a);const u=db.users[+b.id],n=Math.trunc(+b.amount);if(!u||!n||Math.abs(n)>1000)throw"Noto'g'ri qiymat";if(u.refs+n<0)throw"Do'stlar soni manfiy bo'ladi";
    u.refs+=n;dU.add(u.id);logA("Do'st "+(n>0?"+":"")+n+": ID "+u.id,1);notify(u.id,n>0?`Admin sizga ${n} ta do'st qo'shdi.`:`Admin do'stlar sonini ${-n} taga kamaytirdi.`);save();return{refs:u.refs}},
  adm_users:async(a,b)=>{A(a);const q=String(b.q||"").trim().toLowerCase(),pg=Math.max(0,Math.trunc(+b.p)||0);
    let l=Object.values(db.users);if(q)l=l.filter(u=>String(u.id).includes(q)||String(u.name||"").toLowerCase().includes(q));
    l.sort((x,y)=>(y.t||0)-(x.t||0));return{tot:l.length,items:l.slice(pg*20,pg*20+20).map(u=>({id:u.id,n:u.name||"",bal:u.bal,refs:u.refs,ban:u.ban?1:0}))}},
  adm_cfg:async(a,b)=>{A(a);const n=(v,lo,hi)=>{v=Math.trunc(+v);if(!(v>=lo&&v<=hi))throw"Qiymat noto'g'ri";return v};
    const arr=(x,len)=>{const l=String(x).split(",").map(v=>Math.trunc(+v.trim()));if(l.some(v=>!(v>0&&v<=100000))||(len?l.length!==len:(l.length<1||l.length>3)))throw len?"Kunlik bonus 7 ta son bo'lsin":"Yechish miqdori 1-3 ta son bo'lsin";return l};
    const o={REF:n(b.REF,1,1000),MIN_REFS:n(b.MIN_REFS,0,1000),WELCOME:n(b.WELCOME,0,1000),MIN:arr(b.MIN,0),DAYS:arr(b.DAYS,7)};
    Object.assign(CFG,o);db.cfg=o;logA("Sozlamalar o'zgardi",1);save();return{ok:1}},
  adm_pause:async(a,b)=>{A(a);db.pause=b.on?1:0;logA("Texnik ishlar: "+(db.pause?"yoqildi":"o'chirildi"),1);save();return{pause:db.pause}},
  adm_req_add:async(a,b)=>{A(a);if(db.req.length>=5)throw"Ko'pi bilan 5 ta bo'lishi mumkin";const t=String(b.t||"").trim().slice(0,60),v=String(b.v||"").trim();if(!t)throw"Nomini kiriting";const k={id:"r"+(++db.tn),t};
    if(b.k==="priv"){if(!/^-100\d{5,}$/.test(v))throw"Kanal ID -100... ko'rinishida bo'lsin";const l=await tgApi("createChatInviteLink",{chat_id:v,creates_join_request:true,name:"FreeAlmaz"});if(!l.ok)throw"Bot kanalda admin emas (havola yaratilmadi)";k.url=l.result.invite_link;k.chat=v;k.priv=1}
    else{const m=v.match(/^https:\/\/t\.me\/([A-Za-z0-9_]{5,})\/?$/);if(!m)throw"Havola: https://t.me/kanal";const c=await tgApi("getChatMember",{chat_id:"@"+m[1],user_id:ADMIN});if(!c.ok)throw"Bot kanalda admin emas (tekshirib bo'lmaydi)";k.url=v;k.chat="@"+m[1]}
    db.req.push(k);dT=true;logA("Majburiy obuna qo'shildi: "+t);save();return{ok:1}},
  adm_req_del:async(a,b)=>{A(a);db.req=db.req.filter(x=>x.id!==b.id);dT=true;logA("Majburiy obuna o'chirildi");save();return{ok:1}},
  adm_task_add:async(a,b)=>{A(a);const t=String(b.t||"").trim().slice(0,60),r=Math.trunc(+b.r),v=String(b.v||"").trim(),kind=b.k;
    if(!t||!(r>0&&r<=1000))throw"Nom va mukofot (1-1000) kerak";const k={id:"t"+(++db.tn),t,r};
    if(kind==="ref"){const n=Math.trunc(+v);if(!(n>0))throw"Do'stlar sonini kiriting";k.ref=Math.min(n,1000)}
    else if(kind==="pub"){const m=v.match(/^https:\/\/t\.me\/([A-Za-z0-9_]{5,})\/?$/);if(!m)throw"Havola: https://t.me/kanal";k.url=v;k.chat="@"+m[1]}
    else if(kind==="priv"){if(!/^-100\d{5,}$/.test(v))throw"Kanal ID -100... ko'rinishida bo'lsin";
      const l=await tgApi("createChatInviteLink",{chat_id:v,creates_join_request:true,name:"FreeAlmaz"});if(!l.ok)throw"Bot kanalda admin emas (havola yaratilmadi)";
      k.url=l.result.invite_link;k.chat=v;k.priv=1}
    else{if(!/^https:\/\/\S+$/.test(v))throw"Havola https:// bilan boshlansin";k.url=v}
    db.tasks.push(k);dT=true;logA("Vazifa qo'shildi: "+t);save();return{ok:1}},
  adm_task_del:async(a,b)=>{A(a);db.tasks=db.tasks.filter(x=>x.id!==b.id);dT=true;logA("Vazifa o'chirildi");save();return{ok:1}}
};
/* ===== ADMIN XAVFSIZLIGI: ID + yangi imzo + (ixtiyoriy) PIN ===== */
const PIN=E.ADMIN_PIN||"",adm={until:0,fails:0,lock:0},sha=x=>crypto.createHash("sha256").update(String(x)).digest();
if(PIN&&PIN.length<6)console.warn("ADMIN_PIN kamida 6 belgi bo'lsin");
const pinOK=()=>!PIN||Date.now()<adm.until;
const A=(a,free)=>{if(a.id!==ADMIN)throw"Ruxsat yo'q";if(a.ad&&Date.now()/1e3-a.ad>43200)throw"Ilovani Telegram'dan qayta oching";if(!free&&!pinOK())throw"PIN kerak: panelni qulfdan chiqaring"};
const logA=(x,al)=>{db.log.unshift({t:Date.now(),x});db.log.length=Math.min(db.log.length,40);dT=true;if(al)notify(ADMIN,"Admin amali: "+x)};
function resolveWd(id,ok){const w=db.wd[id];if(!w||w.st!=="wait")throw"Allaqachon hal qilingan";
  const u=db.users[w.uid];w.st=ok?"ok":"no";const h=u.hist.find(h=>h.id===id);if(h)h.st=w.st;dU.add(u.id);dW.add(id);
  if(!ok){u.bal+=w.amt;push(u,"+","Qaytarildi",w.amt)}save();
  tgApi("sendMessage",{chat_id:u.id,text:ok?`So'rovingiz tasdiqlandi: ${w.amt} almaz (ID ${w.ff}).`:`So'rovingiz rad etildi, ${w.amt} almaz qaytarildi.`});return w}

const RL=new Map();const limited=(k,max,ms)=>{const n=Date.now(),e=RL.get(k);if(!e||n>e.t){RL.set(k,{t:n+ms,c:1});return false}return ++e.c>max};
setInterval(()=>{const n=Date.now();for(const[k,e]of RL)if(n>e.t)RL.delete(k)},60000).unref();
const CSP="default-src 'self'; script-src 'self' 'unsafe-inline' https://telegram.org; style-src 'self' 'unsafe-inline'; img-src 'self' data: https:; connect-src 'self'; frame-ancestors https://web.telegram.org https://*.telegram.org https://telegram.org; base-uri 'none'; form-action 'none'";
const handle=async(req,res)=>{
  const url=new URL(req.url,"http://x"),send=(c,o)=>{res.writeHead(c,{"Content-Type":"application/json"});res.end(JSON.stringify(o))};
  res.setHeader("X-Content-Type-Options","nosniff");res.setHeader("Referrer-Policy","no-referrer");res.setHeader("Cache-Control","no-store");
  const ip=String(req.headers["x-forwarded-for"]||req.socket.remoteAddress||"").split(",")[0].trim();
  if(url.pathname==="/health"){res.writeHead(200);return res.end("ok")}
  await ready;
  if(req.method==="POST"&&url.pathname==="/tg/"+WH){if(TOKEN&&req.headers["x-telegram-bot-api-secret-token"]!==WS){res.writeHead(403);return res.end()}let b="";for await(const c of req)b+=c;res.writeHead(200);res.end();try{await upd(JSON.parse(b))}catch(e){console.error(e)}return}
  if(req.method==="GET"&&(url.pathname==="/"||url.pathname==="/index.html")){res.writeHead(200,{"Content-Type":"text/html; charset=utf-8","Content-Security-Policy":CSP});return fs.createReadStream(path.join(__dirname,"index.html")).pipe(res)}
  if(req.method==="POST"&&url.pathname.startsWith("/api/")){
    if(limited("ip:"+ip,300,60000))return send(429,{e:"Juda ko'p so'rov"});
    const a=auth(req);if(!a)return send(limited("bad:"+ip,30,60000)?429:401,{e:"Telegram orqali oching"});
    if(limited("u:"+a.id,40,10000))return send(429,{e:"Sekinroq, juda ko'p so'rov"});
    if(url.pathname.startsWith("/api/adm")&&limited("adm:"+ip,60,60000))return send(429,{e:"Juda ko'p so'rov"});
    let b="";for await(const c of req){b+=c;if(b.length>1e4)return send(413,{e:"Katta so'rov"})}
    try{b=JSON.parse(b||"{}")}catch(e){b={}}
    const h=H[url.pathname.slice(5)];if(!h)return send(404,{e:"Topilmadi"});
    try{send(200,await h(a,b))}catch(e){typeof e==="string"?send(400,{e}):(console.error(e),send(500,{e:"Server xatosi"}))}
  }else{res.writeHead(404);res.end()}
};
http.createServer((q,r)=>handle(q,r).catch(e=>{console.error(e);try{if(!r.headersSent)r.writeHead(500);r.end()}catch(_){}})).listen(PORT,()=>console.log(`http://localhost:${PORT}  admin=${ADMIN}${TOKEN?"":"  (BOT_TOKEN yo'q)"}`));

/* ===== BOT: /start, admin tugmalari ===== */
async function upd(x){
  const jq=x.chat_join_request;if(jq){const key=jq.chat.id+":"+jq.from.id;db.jr[key]=1;dJ.add(key);save();return}
  const mc=x.my_chat_member;if(mc){if(mc.chat.type!=="private"&&mc.new_chat_member.status==="administrator")notify(ADMIN,`Bot kanalga admin bo'ldi: ${mc.chat.title||""}\nID: ${mc.chat.id}${mc.chat.username?"\n@"+mc.chat.username:""}`);return}
  const q=x.callback_query;
  if(q){const[,act,id]=(q.data||"").split(":"),ans=text=>tgApi("answerCallbackQuery",{callback_query_id:q.id,text});
    if(q.from.id!==ADMIN)return ans("Ruxsat yo'q");
    if(!pinOK())return ans("Avval ilovada admin PIN ni kiriting");
    try{resolveWd(id,act==="ok")}catch(e){return ans(String(e))}
    await tgApi("editMessageText",{chat_id:q.message.chat.id,message_id:q.message.message_id,text:q.message.text+"\n\nHolat: "+(act==="ok"?"TASDIQLANDI":"RAD ETILDI")});
    return ans(act==="ok"?"Tasdiqlandi":"Rad etildi")}
  const m=x.message;if(!m||!m.text)return;
  if(m.text.startsWith("/start")){const p=m.text.split(" ")[1]||"",url=BASE+(p.startsWith("ref_")?"?ref="+encodeURIComponent(p.slice(4)):"");
    try{user({id:m.from.id,name:m.from.first_name||m.from.username||"",sp:p},"",true);save()}catch(e){return tgApi("sendMessage",{chat_id:m.chat.id,text:String(e)})}
    return tgApi("sendMessage",{chat_id:m.chat.id,text:"Free Almaz: bonus, g'ildirak, vazifalar va do'stlar uchun almaz yig'ing.",...(BASE?{reply_markup:{inline_keyboard:[[{text:"Ochish",web_app:{url}}]]}}:{})})}
  if(m.text==="/users"&&m.from.id===ADMIN){if(!pinOK())return tgApi("sendMessage",{chat_id:m.chat.id,text:"Avval ilovada admin PIN ni kiriting"});
    const l=Object.values(db.users).sort((x,y)=>(y.t||0)-(x.t||0)).slice(0,30);
    return tgApi("sendMessage",{chat_id:m.chat.id,text:`Foydalanuvchilar: ${Object.keys(db.users).length} (oxirgi 30 ta)\n\n`+l.map(u=>`${u.name||"-"} · ${u.id} · ${u.bal} almaz · ${u.refs} do'st`).join("\n")})}
  if(m.text==="/stat"&&m.from.id===ADMIN){if(!pinOK())return tgApi("sendMessage",{chat_id:m.chat.id,text:"Avval ilovada admin PIN ni kiriting"});const pend=Object.values(db.wd).filter(w=>w.st==="wait").length;
    return tgApi("sendMessage",{chat_id:m.chat.id,text:`Foydalanuvchilar: ${Object.keys(db.users).length}\nKutilayotgan so'rovlar: ${pend}`})}
}
(async()=>{await ready;if(!TOKEN)return;
  if(BASE)tgApi("setChatMenuButton",{menu_button:{type:"web_app",text:"Ochish",web_app:{url:BASE}}});
  if(BASE&&E.POLL!=="1"){await tgApi("setWebhook",{url:BASE+"/tg/"+WH,secret_token:WS,allowed_updates:["message","callback_query","chat_join_request","my_chat_member"]});console.log("webhook: yoqildi");return} // hostda: bot uxlamaydi
  await tgApi("deleteWebhook",{});
  for(let off=0;;){const r=await tgApi("getUpdates",{offset:off,timeout:25,allowed_updates:["message","callback_query","chat_join_request","my_chat_member"]},35000);
    if(!r.ok){await new Promise(z=>setTimeout(z,3000));continue}
    for(const x of r.result){off=x.update_id+1;try{await upd(x)}catch(e){console.error(e)}}}})();

process.on("uncaughtException",e=>console.error("uncaught",e));process.on("unhandledRejection",e=>console.error("unhandled",e));
for(const sg of["SIGTERM","SIGINT"])process.on(sg,async()=>{try{clearTimeout(st);await persist()}catch(e){}process.exit(0)}); // deploy paytida oxirgi o'zgarishlarni saqlaydi
