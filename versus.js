// Challenge modes for 2 to 4 players. The room creator is the host and keeps the score;
// everyone talks through one topic on a public MQTT broker.
(()=>{
const T={
ar:{title:'⚔️ تحدي الصحاب',name:'اسمك',create:'اعمل أوضة',join:'ادخل بالكود',code:'كود الأوضة',call:'العب مع اللي في المكالمة',back:'رجوع',wait:'بنوصل...',fail:'معرفناش نوصل للسيرفر. اتأكد من النت وجرب تاني',noroom:'مفيش أوضة بالكود ده',full:'الأوضة مليانة أو اللعبة بدأت',gone:'صاحب الأوضة خرج',lobby:'الأوضة',players:'اللاعيبة',share:'ابعت الكود ده لصحابك',start:'ابدأ',need:'محتاجين لاعبين على الأقل',waithost:'مستنيين صاحب الأوضة يبدأ',mode:'المود',modes:{race:'سباق',steal:'خطف الكلمات',survive:'آخر واحد صامد',duel:'كلمتي ضد كلمتك'},help:{race:'نفس الكلمات للكل. كل كلمة بنقطة، وأول واحد يخلص ياخد نقطتين زيادة',steal:'٤ كلمات مشتركة، ونقطة كل كلمة لأول واحد يجيبها',survive:'كل جولة أضعف واحد يخرج لحد ما يفضل واحد',duel:'كل واحد يكتب كلمة سرية، وكلكم بتلعبوا في نفس الوقت وكل واحد بيخمن كلمة حد تاني'},words:'الكلمات',one:'كلمة',four:'٤ كلمات',rounds:'الجولات',pranks:'مقالب (لخبطة الكيبورد)',on:'شغالة',off:'مقفولة',secret:'اكتب كلمتك السرية (٥ حروف)',send:'تمام',bad:'لازم ٥ حروف من لغة اللعبة',waitwords:'مستنيين باقي الكلمات',round:'جولة',guess:'خمّن كلمة',out:'خرجت من المنافسة 👀',finished:'خلصت! مستني الباقيين',was:'الكلمات كانت',end:'النتيجة النهائية',again:'العب تاني',leave:'خروج',prank:'اتعملك مقلب! 😂',draw:'تعادل'},
en:{title:'⚔️ Challenge friends',name:'Your name',create:'Create room',join:'Join with code',code:'Room code',call:'Play with the voice call',back:'Back',wait:'Connecting...',fail:'Could not reach the server. Check your connection',noroom:'No room with this code',full:'Room is full or already playing',gone:'The host left',lobby:'Room',players:'Players',share:'Send this code to your friends',start:'Start',need:'At least 2 players needed',waithost:'Waiting for the host',mode:'Mode',modes:{race:'Race',steal:'Word steal',survive:'Last standing',duel:'Word duel'},help:{race:'Same words for all. 1 point per word, +2 for finishing first',steal:'4 shared words; each point goes to whoever solves it first',survive:'The weakest player leaves after each round',duel:'Everyone writes a secret word, then all play at once, each guessing another player\'s word'},words:'Words',one:'1 word',four:'4 words',rounds:'Rounds',pranks:'Pranks (scramble keyboard)',on:'On',off:'Off',secret:'Type your secret word (5 letters)',send:'OK',bad:'5 letters in the game language',waitwords:'Waiting for the other words',round:'Round',guess:'Guess the word of',out:'You are out 👀',finished:'Done! Waiting for the others',was:'The words were',end:'Final result',again:'Play again',leave:'Leave',prank:'You got pranked! 😂',draw:'Draw'}};
const t=()=>T[prefs.lang==='en'?'en':'ar'];
const esc=s=>String(s).replace(/[&<>"']/g,c=>'&#'+c.charCodeAt(0)+';');
const uid=()=>Math.random().toString(36).slice(2,10);
let me;try{me=sessionStorage.getItem('rb.id')||uid();sessionStorage.setItem('rb.id',me)}catch(e){me=uid()}
const params=new URLSearchParams(location.search),inDiscord=location.hostname.endsWith('discordsays.com');
// Discord's proxy is picky about the path, so try each form in turn
const PROXY='wss://'+location.host;
const BROKERS=inDiscord?['/.proxy/mqtt','/.proxy/mqtt/','/mqtt','/mqtt/'].map(p=>PROXY+p):['wss://public.cloud.shiftr.io'];
const VER='v6';
let netErr='';

// ---- minimal MQTT 3.1.1 over WebSocket (QoS 0) ----
const enc=new TextEncoder(),dec=new TextDecoder();
const str=s=>{const b=enc.encode(s);return[b.length>>8,b.length&255,...b]};
const pkt=(h,body)=>{const len=[];let n=body.length;do{let d=n%128;n=Math.floor(n/128);len.push(n?d|128:d)}while(n);return new Uint8Array([h,...len,...body])};
function connect(topic,onMsg,onReady,onFail){
  let ws,buf=new Uint8Array(0),ping,closed=false,ready=false,retry,at=0,hang;
  netErr='';
  const failTimer=setTimeout(()=>{if(!ready){api.close();onFail()}},inDiscord?20000:9000);
  function open(){
    try{ws=new WebSocket(BROKERS[at%BROKERS.length],'mqtt')}catch(e){netErr=e.name;onFail();return}
    const sock=ws;clearTimeout(hang);hang=setTimeout(()=>{if(!ready){netErr+=' '+(at%BROKERS.length)+':timeout';sock.close()}},4500);
    ws.binaryType='arraybuffer';buf=new Uint8Array(0);
    ws.onopen=()=>ws.send(pkt(0x10,[...str('MQTT'),4,0xC2,0,60,...str('rb'+me+uid()),...str('public'),...str('public')]));
    ws.onmessage=e=>{const a=new Uint8Array(e.data),m=new Uint8Array(buf.length+a.length);m.set(buf);m.set(a,buf.length);buf=m;
      for(;;){let i=1,len=0,mul=1,d;do{if(i>=buf.length)return;d=buf[i++];len+=(d&127)*mul;mul*=128}while(d&128);if(buf.length<i+len)return;
        const type=buf[0]>>4,body=buf.slice(i,i+len);buf=buf.slice(i+len);
        if(type===2){if(body[1]){netErr+=' auth'+body[1];ws.close();return}ws.send(pkt(0x82,[0,1,...str(topic),0]))}
        else if(type===9){clearInterval(ping);ping=setInterval(()=>ws.readyState===1&&ws.send(new Uint8Array([0xC0,0])),25000);if(!ready){ready=true;clearTimeout(failTimer);clearTimeout(hang);onReady()}}
        else if(type===3&&len<20000){const n=body[0]*256+body[1];try{onMsg(JSON.parse(dec.decode(body.slice(2+n))))}catch(e){console.warn(e)}}}};
    ws.onclose=e=>{clearInterval(ping);clearTimeout(hang);if(!ready){netErr+=' '+(at%BROKERS.length)+':'+e.code;at++}if(!closed)retry=setTimeout(open,ready?1500:900)};
  }
  const api={send(o){if(ws&&ws.readyState===1)ws.send(pkt(0x30,[...str(topic),...enc.encode(JSON.stringify(o))]))},
    close(){closed=true;clearTimeout(retry);clearTimeout(failTimer);clearTimeout(hang);clearInterval(ping);if(ws)ws.close()}};
  open();return api;
}

// ---- match state ----
let net=null,isHost=false,S=null,name='',saved=null,tick=null,lastState=0,lastSent=0,deadline=0,shownKey='',myRound='',mine={rows:[],solved:[]},myWord='',seenPranks={},nextAt=0,lastLoop=0,myWr='';
let cfg={mode:'race',count:1,rounds:3,pranks:false};
const modal_=html=>{modal(html)};
const on=(id,fn)=>{const e=$(id);if(e)e.onclick=fn};

function home(){
  const x=t();let n='';try{n=localStorage.getItem('rb.name')||''}catch(e){}
  modal_('<h2>'+x.title+'</h2><input class="field" id="vName" maxlength="12" placeholder="'+x.name+'">'+
    (params.get('instance_id')?btn('vCall',x.call):'')+btn('vCreate',x.create)+'<input class="field" id="vCode" maxlength="5" placeholder="'+x.code+'" style="text-transform:uppercase;text-align:center">'+btn('vJoin',x.join,true)+btn('mClose',x.back,true));
  $('vName').value=n;
  const go=(code,how)=>{name=$('vName').value.trim().slice(0,12);if(!name){$('vName').focus();return}try{localStorage.setItem('rb.name',name)}catch(e){}enter(code,how)};
  on('vCreate',()=>{const A='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';go(Array.from({length:5},()=>A[Math.floor(Math.random()*A.length)]).join(''),'host')});
  on('vJoin',()=>{const c=$('vCode').value.trim().toUpperCase();if(c.length===5)go(c,'guest');else $('vCode').focus()});
  on('vCall',()=>go('D-'+params.get('instance_id').replace(/[^\w-]/g,'').slice(-40),'auto'));
  on('mClose',close);
}
let room='';
function enter(code,how){
  room=code;saved={lang:prefs.lang,mode:prefs.mode,count:prefs.count,cat:prefs.cat};
  S=null;isHost=false;shownKey='';myRound='';seenPranks={};myWord='';lastState=0;
  window.VS={locked:()=>!S||S.phase!=='play'||myRound!==S.rid||myDone()||amOut(),progress:sendMe,leave};
  stopTimer();modal_('<h2>'+t().wait+'</h2>'+btn('mClose',t().back,true));on('mClose',leave);
  net=connect('rubaiya1/'+room,receive,()=>{
    if(how==='host')becomeHost();
    else{const started=Date.now();const wait=setInterval(()=>{if(!net||isHost){clearInterval(wait);return}if(S){clearInterval(wait);return}
      if(Date.now()-started>3500){clearInterval(wait);if(how==='auto')becomeHost();else{toast(t().noroom,2500);leave()}}else sendMe()},700)}
    clearInterval(tick);lastLoop=Date.now();tick=setInterval(loop,500);
  },()=>{toast(t().fail+' ['+VER+netErr.slice(-60)+']',15000);leave()});
}
function becomeHost(){
  isHost=true;S={host:me,phase:'lobby',cfg,lang:prefs.lang,rid:'',round:0,total:0,answers:[],setter:'',claimed:{},left:0,
    players:[newPlayer(me,name)]};broadcast();render();
}
const newPlayer=(id,n)=>({id,name:n,score:0,out:false,hasWord:false,rows:[],solved:[],done:false,wins:0,seen:Date.now(),at:0,word:''});
function leave(){
  if(net){if(S)net.send({k:'bye',id:me});const n=net;setTimeout(()=>n.close(),200)}
  net=null;clearInterval(tick);window.VS=null;document.body.classList.remove('vs');$('vsBar').innerHTML='';unscramble();
  if(saved){Object.assign(prefs,saved);saved=null;load()}
  close();
}

// ---- messages ----
function receive(m){
  if(!m||typeof m!=='object')return;
  if(m.k==='s'){
    if(isHost){if(m.from!==me&&S.phase==='lobby'&&String(m.from)<me){isHost=false}else return}
    if(!m.S||!Array.isArray(m.S.players))return;
    const p=m.S.players.find(p=>p.id===me);
    if(!p){if(m.S.players.length>=4||m.S.phase!=='lobby'){toast(t().full,2500);leave()}else sendMe();return}
    S=m.S;lastState=Date.now();deadline=Date.now()+(+S.left||0);apply();
  }else if(isHost&&m.k==='p')hostProgress(m);
  else if(isHost&&m.k==='bye'){drop(m.id)}
  else if(!isHost&&m.k==='bye'&&S&&m.id===S.host){toast(t().gone,3000);leave()}
}
function sendMe(){
  if(!net)return;lastSent=Date.now();
  if(window.VS&&S&&S.phase==='play'&&myRound===S.rid){
    mine.rows=G.guesses.map(g=>G.answers.map(a=>score(g,a).map(c=>c[0]).join('')).join(' '));
    mine.solved=G.answers.map((_,b)=>solvedAt(b));
  }
  const m={k:'p',id:me,name,word:myWord,wr:myWr,rid:myRound,rows:mine.rows,solved:mine.solved};
  if(isHost)hostProgress(m);else net.send(m);
}
function hostProgress(m){
  if(typeof m.id!=='string')return;
  let p=S.players.find(p=>p.id===m.id);
  if(!p){if(S.phase!=='lobby'||S.players.length>=4){broadcast();return}p=newPlayer(m.id,String(m.name||'?').slice(0,12));S.players.push(p);p.seen=Date.now();broadcast();render();return}
  p.seen=Date.now();
  if(S.phase==='words'&&m.wr===S.wr&&valid(m.word)&&!p.word){p.word=m.word;p.hasWord=true;broadcast();render()}
  if(S.phase!=='play'||m.rid!==S.rid||p.out||!Array.isArray(m.rows)||!Array.isArray(m.solved))return;
  const rows=m.rows.slice(0,baseTries()).map(r=>String(r).replace(/[^omn ]/g,'').slice(0,23));
  if(rows.length<p.rows.length)return;
  const changed=rows.length!==p.rows.length;p.rows=rows;
  S.answers.forEach((_,b)=>{const r=Number.isInteger(m.solved[b])?m.solved[b]:-1;if(r<0||p.solved[b]>=0)return;
    p.solved[b]=r;p.wins++;
    if(S.cfg.mode==='race')p.score++;
    if(S.cfg.mode==='steal'&&!S.claimed[b]){S.claimed[b]=p.id;p.score++}});
  const all=S.answers.every((_,b)=>p.solved[b]>=0);
  if(!p.done&&(all||p.rows.length>=baseTries())){p.done=true;p.at=Date.now();
    if(all&&S.cfg.mode==='race'&&!S.players.some(q=>q!==p&&q.done&&S.answers.every((_,b)=>q.solved[b]>=0)))p.score+=2;
    if(all&&S.cfg.mode==='duel')p.score+=7-p.rows.length}
  if(changed){broadcast();render();checkRound()}
}
const valid=w=>typeof w==='string'&&(S.lang==='en'?/^[a-z]{5}$/:/^[\u0621-\u064A]{5}$/).test(w);
function drop(id){
  S.players=S.players.filter(p=>p.id!==id);
  if(S.phase!=='lobby'&&S.phase!=='end'&&S.players.length<2)finish();else{broadcast();render();if(S.phase==='play')checkRound()}
}
function broadcast(){if(!net||!isHost)return;S.left=Math.max(0,deadline-Date.now());
  net.send({k:'s',from:me,S:{...S,answers:S.answers,players:S.players.map(({word,seen,...p})=>p)}})}

// ---- host game flow ----
function startMatch(){
  if(S.players.length<2){toast(t().need);return}
  const c=cfg;S.cfg={...c,count:c.mode==='steal'?4:c.mode==='duel'?1:c.count};S.lang=prefs.lang;
  S.players.forEach(p=>Object.assign(p,{score:0,out:false,word:'',hasWord:false,rows:[],solved:[],done:false,wins:0}));
  S.round=0;S.match=uid();
  S.total=c.mode==='survive'?S.players.length-1:c.rounds;
  if(c.mode==='duel')askWords();else nextRound();
}
// duel: fresh secret words every round, then everybody plays at once
function askWords(){S.players.forEach(p=>Object.assign(p,{word:'',hasWord:false}));S.wr=S.match+'-w'+(S.round+1);S.phase='words';broadcast();apply()}
const answersFor=id=>S.cfg.mode==='duel'?[(S.targets||{})[id]]:S.answers;
function nextRound(){
  S.round++;
  S.targets={};S.owners={};
  if(S.cfg.mode==='duel'){const n=S.players.length,shift=(S.round-1)%(n-1)+1;
    S.players.forEach((p,i)=>{const w=S.players[(i+shift)%n];S.targets[p.id]=w.word;S.owners[p.id]=w.id})}
  Object.assign(prefs,{lang:S.lang,mode:'vs',count:S.cfg.count,cat:'all'});
  S.answers=S.cfg.mode==='duel'?['']:pick(Math.random);S.claimed={};
  S.players.forEach(p=>Object.assign(p,{rows:[],solved:S.answers.map(()=>-1),done:false}));
  S.rid=S.match+'-'+S.round;S.phase='play';deadline=Date.now()+(S.cfg.count===4?240000:120000);
  broadcast();apply();
}
function checkRound(){
  if(S.phase!=='play')return;
  const active=S.players.filter(p=>!p.out);
  if(!(Date.now()>=deadline||active.every(p=>p.done)||(S.cfg.mode==='steal'&&S.answers.every((_,b)=>S.claimed[b]))))return;
  // +2 to the writer whose word beat the player who got it
  if(S.cfg.mode==='duel')active.forEach(p=>{const w=S.players.find(q=>q.id===S.owners[p.id]);if(w&&!(p.solved[0]>=0))w.score+=2});
  if(S.cfg.mode==='survive'&&active.length>1){
    const rank=p=>{const solved=p.solved.filter(r=>r>=0).length,last=p.rows[p.rows.length-1]||'';
      return solved*1e9+(solved?(20-p.rows.length)*1e7-(p.at%1e7)/10:(last.split('o').length-1)*100+(last.split('m').length-1))};
    const loser=active.slice().sort((a,b)=>rank(a)-rank(b))[0];loser.out=true;
    S.players.forEach(p=>{if(!p.out)p.score++});
  }
  S.phase='between';nextAt=Date.now()+7000;broadcast();apply();
}
function finish(){S.phase='end';broadcast();apply()}
function loop(){
  if(!net||!S)return;const now=Date.now();
  // after the phone slept, don't treat everyone as gone
  if(now-lastLoop>4000){lastState=lastState&&now;S.players.forEach(p=>p.seen=now)}lastLoop=now;
  if(isHost){
    S.players.filter(p=>p.id!==me&&now-p.seen>20000).forEach(p=>drop(p.id));
    if(S.phase==='words'&&S.players.every(p=>p.hasWord))nextRound();
    else if(S.phase==='play')checkRound();
    else if(S.phase==='between'&&now>=nextAt){const alive=S.players.filter(p=>!p.out).length;
      if(S.round>=S.total||(S.cfg.mode==='survive'&&alive<2))finish();else if(S.cfg.mode==='duel')askWords();else nextRound()}
    broadcast();
  }else if(lastState&&now-lastState>25000){toast(t().gone,3000);leave();return}
  if(!isHost&&now-lastSent>1500)sendMe();
  clock();
}

// ---- screen ----
const self=()=>S&&S.players.find(p=>p.id===me);
const amOut=()=>!!(self()&&self().out);
const myDone=()=>G.guesses.length>=maxTries()||G.answers.every((_,b)=>solvedAt(b)>=0||(S.cfg.mode==='steal'&&S.claimed[b]));
function apply(){
  if(S.phase==='words'&&myWr!==S.wr){myWr=S.wr;myWord='';shownKey=''}
  if(S.phase==='play'&&myRound!==S.rid){
    Object.assign(prefs,{lang:S.lang,mode:'vs',count:S.cfg.count===4?4:1,cat:'all'});
    myRound=S.rid;mine={rows:[],solved:[]};seenPranks={};
    const answers=answersFor(me);if(answers.length!==prefs.count||!answers.every(valid))return;
    G={answers:answers.slice(),guesses:[],hints:[],done:false,hard:false,time:0,score:0,started:false};
    cur='';busy=false;document.body.classList.add('vs');close();build();shownKey='';
    if(S.cfg.mode==='duel'){const w=S.players.find(p=>p.id===S.owners[me]);if(w)toast(t().guess+' '+w.name,3000)}else if(amOut())toast(t().out,3000);
  }
  if(S.cfg.pranks&&S.phase==='play')for(const p of S.players){if(p.id===me)continue;const n=p.solved.filter(r=>r>=0).length;if(n>(seenPranks[p.id]||0)){seenPranks[p.id]=n;scramble()}}
  render();
}
function clock(){const e=$('vsClock');if(!e)return;const s=Math.max(0,Math.ceil((deadline-Date.now())/1000));e.textContent=Math.floor(s/60)+':'+String(s%60).padStart(2,'0')}
let scr;
function scramble(){if(amOut())return;document.querySelectorAll('#kb .kr').forEach(r=>[...r.children].forEach(k=>k.style.order=Math.floor(Math.random()*99)));toast(t().prank);clearTimeout(scr);scr=setTimeout(unscramble,5000)}
function unscramble(){document.querySelectorAll('#kb .k').forEach(k=>k.style.order='')}
function bar(){
  const x=t();
  $('vsBar').innerHTML='<div class="vsTop"><button id="vLeave">✕ '+x.leave+'</button><span>'+x.modes[S.cfg.mode]+' • '+x.round+' '+S.round+'/'+S.total+'</span><b id="vsClock"></b></div><div class="vsPl">'+
    S.players.map(p=>'<div class="'+(p.out?'gone':'')+(p.id===me?' self':'')+'"><span>'+esc(p.name)+(p.out?' 💀':p.done?' ✓':'')+' <b>'+(+p.score||0)+'</b></span>'+
      (p.id===me?'':'<div class="mini">'+p.solved.map((_,b)=>'<div>'+p.rows.slice(-6).map(r=>'<p>'+[...(r.split(' ')[b]||'')].map(c=>'<i class="'+(c==='o'?'o':c==='m'?'m':'')+'"></i>').join('')+'</p>').join('')+'</div>').join('')+'</div>')+'</div>').join('')+'</div>';
  on('vLeave',leave);clock();
  if(S.cfg.mode==='steal')S.answers.forEach((_,b)=>{const el=$('boards').children[b],who=S.players.find(p=>p.id===S.claimed[b]);if(!el)return;el.classList.toggle('taken',!!who&&who.id!==me);el.dataset.who=who?who.name:''});
}
const ranking=()=>'<div class="vsRank">'+S.players.slice().sort((a,b)=>(a.out-b.out)||(b.score-a.score)).map((p,i)=>'<div><span>'+(['🥇','🥈','🥉'][i]||'▫️')+' '+esc(p.name)+'</span><b>'+(+p.score||0)+'</b></div>').join('')+'</div>';
function render(){
  if(!S||!net)return;const x=t();
  if(S.phase==='play'){bar();return}
  const key=S.phase+S.round+(S.wr||'')+JSON.stringify([S.players.map(p=>[p.id,p.name,p.hasWord]),isHost,cfg]);
  if(key===shownKey&&$('modal').classList.contains('open'))return;shownKey=key;
  const leaveBtn=btn('mClose',x.leave,true);
  if(S.phase==='lobby'){
    const seg_=(k,items)=>'<div class="seg vsSeg">'+items.map(([v,l])=>'<button data-k="'+k+'" data-v="'+v+'" aria-pressed="'+(String(cfg[k])===String(v))+'">'+l+'</button>').join('')+'</div>';
    modal_('<h2>'+x.lobby+'</h2>'+(room.startsWith('D-')?'':'<p>'+x.share+'</p><div class="vsCode">'+esc(room)+'</div>')+'<p>'+x.players+' ('+S.players.length+'/4)</p><div class="words">'+S.players.map(p=>'<span>'+esc(p.name)+'</span>').join('')+'</div>'+
      (isHost?'<p>'+x.mode+'</p>'+seg_('mode',Object.entries(x.modes))+'<p>'+x.help[cfg.mode]+'</p>'+
        (cfg.mode==='race'||cfg.mode==='survive'?'<p>'+x.words+'</p>'+seg_('count',[[1,x.one],[4,x.four]]):'')+
        (cfg.mode!=='survive'?'<p>'+x.rounds+'</p>'+seg_('rounds',[[3,'3'],[5,'5']]):'')+
        (cfg.mode==='race'||cfg.mode==='steal'?'<p>'+x.pranks+'</p>'+seg_('pranks',[[false,x.off],[true,x.on]]):'')+btn('vStart',x.start)
       :'<p>'+x.waithost+'</p>')+leaveBtn);
    document.querySelectorAll('#card [data-k]').forEach(b=>b.onclick=()=>{const k=b.dataset.k,v=b.dataset.v;cfg[k]=k==='mode'?v:k==='pranks'?v==='true':+v;S.cfg=cfg;const top=$('card').scrollTop;render();$('card').scrollTop=top});
    on('vStart',startMatch);
  }else if(S.phase==='words'){
    const p=self();
    const typed=$('vWord')?$('vWord').value:'';
    modal_('<h2>'+x.modes.duel+'</h2><p>'+x.round+' '+(S.round+1)+'/'+S.total+'</p>'+(p&&p.hasWord||myWord?'<p>'+x.waitwords+'</p>':'<p>'+x.secret+'</p><input class="field" id="vWord" maxlength="5" autocomplete="off" style="text-align:center">'+btn('vSend',x.send))+
      '<div class="words">'+S.players.map(p=>'<span>'+esc(p.name)+(p.hasWord?' ✓':' …')+'</span>').join('')+'</div>'+leaveBtn);
    if($('vWord'))$('vWord').value=typed;
    on('vSend',()=>{const w=$('vWord').value.trim().toLowerCase().replace(/[\u064B-\u0652]/g,'');if(!valid(w)){toast(x.bad);return}if(!known(w)){toast(known(w)===null?L().dictwait:L().unknown);return}myWord=w;sendMe();shownKey='';render()});
  }else if(S.phase==='between'){
    bar();
    modal_('<h2>'+x.round+' '+S.round+'/'+S.total+'</h2><p>'+x.was+'</p>'+meaningsHTML(S.cfg.mode==='duel'?Object.values(S.targets):S.answers)+ranking()+leaveBtn);
  }else{
    modal_('<h2>'+x.end+' 🏆</h2>'+ranking()+(isHost?btn('vAgain',x.again):'<p>'+x.waithost+'</p>')+leaveBtn);
    on('vAgain',()=>{S.phase='lobby';S.rid='';myWord='';broadcast();render()});
    const top=S.players.slice().sort((a,b)=>(a.out-b.out)||(b.score-a.score))[0];if(top&&top.id===me)burst(220);
  }
  on('mClose',leave);
}
$('bVs').onclick=e=>{e.currentTarget.blur();if(busy)return;menu(false);home()};
})();
