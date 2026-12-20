// Turbo Kart Racer - multiplayer relay server (no dependencies, Node 18+)
// Serves the game files from ./public and relays player state over WebSocket (/ws).
'use strict';
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const PORT=process.env.PORT||3000,PUB=path.join(__dirname,'public'),MAX=6;
const MIME={'.html':'text/html; charset=utf-8','.js':'text/javascript; charset=utf-8','.json':'application/json','.png':'image/png','.jpg':'image/jpeg'};

const server=http.createServer((req,res)=>{
  let u=decodeURIComponent((req.url||'/').split('?')[0]);if(u==='/')u='/index.html';
  const f=path.normalize(path.join(PUB,u));
  if(!f.startsWith(PUB)){res.writeHead(403);return res.end('forbidden');}
  fs.readFile(f,(e,d)=>{
    if(e){res.writeHead(404);return res.end('not found');}
    res.writeHead(200,{'Content-Type':MIME[path.extname(f)]||'application/octet-stream','Cache-Control':'no-cache'});res.end(d);
  });
});

/* ---- minimal RFC6455 websocket ---- */
const GUID='258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
function frame(op,payload){
  const len=payload.length;let h;
  if(len<126){h=Buffer.from([0x80|op,len]);}
  else if(len<65536){h=Buffer.alloc(4);h[0]=0x80|op;h[1]=126;h.writeUInt16BE(len,2);}
  else{h=Buffer.alloc(10);h[0]=0x80|op;h[1]=127;h.writeBigUInt64BE(BigInt(len),2);}
  return Buffer.concat([h,payload]);
}
class Conn{
  constructor(sock,onMsg,onClose){
    this.sock=sock;this.buf=Buffer.alloc(0);this.frag=[];this.fragOp=0;this.alive=true;this.closed=false;this.onMsg=onMsg;this.onClose=onClose;
    sock.on('data',d=>{try{this.buf=Buffer.concat([this.buf,d]);this.parse();}catch(e){this.close();}});
    sock.on('close',()=>this.close());sock.on('error',()=>this.close());
    sock.setNoDelay(true);
  }
  send(obj){if(this.closed)return;try{this.sock.write(frame(1,Buffer.from(typeof obj==='string'?obj:JSON.stringify(obj))));}catch(e){}}
  close(){if(this.closed)return;this.closed=true;try{this.sock.write(frame(8,Buffer.alloc(0)));}catch(e){}try{this.sock.destroy();}catch(e){}this.onClose&&this.onClose();}
  parse(){
    for(;;){
      const b=this.buf;if(b.length<2)return;
      const fin=!!(b[0]&0x80),op=b[0]&15,masked=!!(b[1]&0x80);let len=b[1]&0x7f,off=2;
      if(len===126){if(b.length<4)return;len=b.readUInt16BE(2);off=4;}
      else if(len===127){if(b.length<10)return;len=Number(b.readBigUInt64BE(2));off=10;}
      if(len>1<<20){this.close();return;}
      const need=off+(masked?4:0)+len;if(b.length<need)return;
      let p=b.subarray(off+(masked?4:0),need);
      if(masked){const m=b.subarray(off,off+4);p=Buffer.from(p);for(let i=0;i<p.length;i++)p[i]^=m[i&3];}
      this.buf=b.subarray(need);
      if(op===8){this.close();return;}
      if(op===9){this.sock.write(frame(10,p));continue;}
      if(op===10){this.alive=true;continue;}
      if(op===1||op===2||op===0){
        if(op!==0){this.fragOp=op;this.frag=[];}
        this.frag.push(p);
        if(fin){const all=Buffer.concat(this.frag);this.frag=[];if(this.fragOp===1)this.onMsg(all.toString('utf8'));}
      }
    }
  }
  ping(){if(this.closed)return;if(!this.alive){this.close();return;}this.alive=false;try{this.sock.write(frame(9,Buffer.alloc(0)));}catch(e){}}
}
server.on('upgrade',(req,sock)=>{
  if(!/^\/ws/.test(req.url||'')||!req.headers['sec-websocket-key']){sock.destroy();return;}
  const acc=crypto.createHash('sha1').update(req.headers['sec-websocket-key']+GUID).digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+acc+'\r\n\r\n');
  const me={conn:null,room:null,slot:-1,name:'player'};
  me.conn=new Conn(sock,txt=>onMsg(me,txt),()=>leave(me));
});
setInterval(()=>{for(const r of rooms.values())for(const p of r.players.values())p.conn.ping();},25000);

/* ---- rooms ---- */
const rooms=new Map();
const pub=r=>({t:'room',code:r.code,host:r.host,map:r.map,started:r.started,players:[...r.players.entries()].map(([s,p])=>({slot:s,name:p.name}))});
function broadcast(r,obj,except){const txt=JSON.stringify(obj);for(const [s,p] of r.players)if(s!==except)p.conn.send(txt);}
function sendRoom(r){for(const [s,p] of r.players)p.conn.send(Object.assign(pub(r),{you:s}));}
function newCode(){const A='ABCDEFGHJKLMNPQRSTUVWXYZ';for(;;){let c='';for(let i=0;i<4;i++)c+=A[crypto.randomInt(A.length)];if(!rooms.has(c))return c;}}
function leave(me){
  const r=me.room;if(!r)return;me.room=null;
  r.players.delete(me.slot);
  if(!r.players.size){rooms.delete(r.code);return;}
  if(r.host===me.slot)r.host=Math.min(...r.players.keys());
  broadcast(r,{t:'left',s:me.slot});sendRoom(r);
}
function onMsg(me,txt){
  let m;try{m=JSON.parse(txt);}catch(e){return;}
  if(!m||typeof m.t!=='string')return;
  if(m.t==='join'){
    if(me.room)return;
    me.name=String(m.name||'player').slice(0,14);
    let r;
    if(m.create){r={code:newCode(),host:0,map:0,started:false,players:new Map()};rooms.set(r.code,r);}
    else{r=rooms.get(String(m.room||'').toUpperCase().trim());}
    if(!r)return me.conn.send({t:'err',m:'방을 찾을 수 없습니다'});
    if(r.started)return me.conn.send({t:'err',m:'이미 게임이 시작된 방입니다'});
    if(r.players.size>=MAX)return me.conn.send({t:'err',m:'방이 가득 찼습니다 (최대 '+MAX+'명)'});
    let s=0;while(r.players.has(s))s++;
    if(m.create)r.host=s;
    me.room=r;me.slot=s;r.players.set(s,{conn:me.conn,name:me.name});
    sendRoom(r);return;
  }
  const r=me.room;if(!r)return;
  if(m.t==='map'&&r.host===me.slot&&!r.started){r.map=Math.max(0,Math.min(20,m.i|0));sendRoom(r);}
  else if(m.t==='start'&&r.host===me.slot&&!r.started){
    r.started=true;
    broadcast(r,{t:'start',map:r.map,seed:crypto.randomInt(1,2**31-1),players:pub(r).players});
  }
  else if(m.t==='lobby'&&r.host===me.slot){r.started=false;sendRoom(r);}
  else if(m.t==='st'||m.t==='ev'){m.s=me.slot;broadcast(r,m,me.slot);}
}
server.listen(PORT,()=>console.log('Turbo Kart Racer server on :'+PORT));
