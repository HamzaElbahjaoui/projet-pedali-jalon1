// Tableau de bord Pedali : affiche ce que serveur.py envoie, sans refaire les calculs de Spark.
const $=i=>document.getElementById(i), css=n=>getComputedStyle(document.documentElement).getPropertyValue(n).trim();
const VILLES=["Casablanca","Rabat","Marrakech","Tanger"], COUL={BIKE:"--s1",EBIKE:"--s2",SCOOTER:"--s3"};
const ACTION={RESERVED:"Réservé",UNLOCKED:"Déverrouillé",ENDED:"Terminé",CANCELLED:"Annulé",FAULT_REPORTED:"Panne"};
const ZONE={residentiel:"Résidentiel",centre_affaires:"Centre d'affaires",gare:"Gare",universite:"Université",plage:"Plage",tourisme:"Tourisme"};
const PER={matin:"Matin",journee:"Journée",soir:"Soir"};
const nf=new Intl.NumberFormat("fr-FR"), f=n=>n==null?"–":nf.format(Math.round(n));
const pc=x=>x==null?"–":(x*100).toFixed(1).replace(".",",")+" %";
const esc=s=>String(s??"–").replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));
const hash=decodeURIComponent(location.hash.slice(1));
let lusAvant=null,charge=false,ville=VILLES.includes(hash)?hash:VILLES[0], st={}, parVille={}, bornes={}, seq=0, vols=[], alertes=[], feed=[], gold=null, graph=null, vide=null, hits={map:[],bars:[],graph:[]};

async function get(u){const r=await fetch(u);return r.json()}
VILLES.forEach(v=>{const b=document.createElement("button");b.textContent=v;b.onclick=()=>{ville=v;vols=[];alertes=[];maj()};$("villes").append(b)});
function maj(){[...$("villes").children].forEach(b=>b.setAttribute("aria-pressed",b.textContent==ville));
 document.querySelectorAll(".v").forEach(e=>e.textContent=ville);dessVilles();dessBars();dessGraph()}
function ctx(id){const c=$(id),r=devicePixelRatio||1,w=c.clientWidth,h=+c.getAttribute("height0")||(c.setAttribute("height0",c.getAttribute("height")),+c.getAttribute("height0"));
 if(c.width!=Math.round(w*r)){c.width=Math.round(w*r)}if(c.height!=Math.round(h*r)){c.height=Math.round(h*r);c.style.height=h+"px"}
 const x=c.getContext("2d");x.setTransform(r,0,0,r,0,0);x.clearRect(0,0,w,h);return[x,w,h]}
function pos(s,w,h){const b=bornes[s.city],m=26;return[m+(s.lon-b[0])/(b[1]-b[0])*(w-2*m),h-m-(s.lat-b[2])/(b[3]-b[2])*(h-2*m)]}
function etiq(x,t,px,py,w){x.font="600 14px system-ui";const l=x.measureText(t).width;px=Math.max(l/2+4,Math.min(w-l/2-4,px));
 x.fillStyle=css("--surf");x.globalAlpha=.85;x.fillRect(px-l/2-3,py-13,l+6,18);x.globalAlpha=1;x.fillStyle=css("--ink");x.textAlign="center";x.fillText(t,px,py)}

let derniere=0;
function boucle(){requestAnimationFrame(boucle);const t=performance.now(),z=$("map").getBoundingClientRect();
 if(t-derniere<40||z.bottom<0||z.top>innerHeight)return;derniere=t;   // 25 images par seconde, et seulement si la carte est visible
 const[x,w,h]=ctx("map");hits.map=[];
 if(parVille[ville]){const surf=css("--surf");
 vols=vols.filter(v=>t-v.t0<2600);alertes=alertes.filter(a=>t-a.t0<2500);
 for(const v of vols){if(t<v.t0)continue;const[a,b]=pos(v.a,w,h),[c,d]=pos(v.b,w,h);x.globalAlpha=.22;x.strokeStyle=css(v.c);x.lineWidth=2;x.beginPath();x.moveTo(a,b);x.lineTo(c,d);x.stroke();x.globalAlpha=1}
 for(const s of parVille[ville]){const[a,b]=pos(s,w,h);x.fillStyle=css("--axis");x.beginPath();x.arc(a,b,4,0,7);x.fill();
  hits.map.push([a,b,12,`<b>${s.station_id}</b><br>${esc(s.district)}, ${ZONE[s.zone_type]}<br>${s.capacity} bornes`])}
 for(const q of alertes){if(t<q.t0)continue;const[a,b]=pos(q.a,w,h),k=(t-q.t0)/2500;x.globalAlpha=1-k;x.strokeStyle=css("--crit");x.lineWidth=2;x.beginPath();x.arc(a,b,5+16*k,0,7);x.stroke();x.globalAlpha=1}
 for(const v of vols){if(t<v.t0)continue;const k=Math.min(1,(t-v.t0)/2300),[a,b]=pos(v.a,w,h),[c,d]=pos(v.b,w,h);x.fillStyle=css(v.c);x.strokeStyle=surf;x.lineWidth=2;x.beginPath();x.arc(a+(c-a)*k,b+(d-b)*k,6,0,7);x.fill();x.stroke()}
 if(vide&&st[vide.id]&&st[vide.id].city==ville){const[a,b]=pos(st[vide.id],w,h);x.strokeStyle=css("--crit");x.lineWidth=2.5;x.beginPath();x.arc(a,b,9,0,7);x.stroke();etiq(x,"⚠ "+vide.id+" se vide",a,b-15,w)}}
}

function dessVilles(){if(!gold)return;const g=gold;$("tv").innerHTML=VILLES.map(c=>{const a=g.totaux.find(r=>r.city==c)||{},b=g.sliding.find(r=>r.city==c)||{};return`<tr class="${c==ville?"choisie":""}"><td>${c}</td><td class="num">${f(a.nb_trajets)}</td><td class="num">${f(a.ca_mad)}</td><td class="num">${pc(b.taux_pannes)}</td><td class="num">${pc(b.taux_annulation)}</td></tr>`}).join("");}
function dessBars(){const[x,w,h]=ctx("bars");hits.bars=[];if(!gold)return;
 const tot=gold.totaux.find(r=>r.city==ville)||{},sl=gold.sliding.find(r=>r.city==ville)||{};
 $("tuiles").innerHTML=[["Trajets terminés",f(tot.nb_trajets)],["Chiffre d'affaires",f(tot.ca_mad)+" MAD"],["Durée moyenne",f(tot.duree_moy_s/60)+" min"],["Taux de pannes",pc(sl.taux_pannes)]].map(a=>`<div class="carte"><span>${a[0]}</span><b>${a[1]}</b></div>`).join("");
 const d=gold.fenetres.filter(r=>r.city==ville).sort((a,b)=>a.debut<b.debut?-1:1).slice(-36);if(!d.length)return;$("calcul").textContent="Heure simulée, calculée jusqu'à "+d.at(-1).fin.slice(11,16).replace(":"," h ")+".";
 const g=34,bas=h-22,haut=10,mx=Math.max(...d.map(r=>r.nb_trajets)),pas=[5,10,20,25,50,100,200].find(p=>mx/p<=4)||500,top=Math.ceil(mx/pas)*pas,y=v=>bas-(bas-haut)*v/top;
 x.font="13px system-ui";x.textAlign="right";for(let v=0;v<=top;v+=pas){x.strokeStyle=css(v?"--grid":"--axis");x.lineWidth=1;x.beginPath();x.moveTo(g,Math.round(y(v))+.5);x.lineTo(w,Math.round(y(v))+.5);x.stroke();x.fillStyle=css("--ink2");x.fillText(v,g-6,y(v)+4)}
 const e=(w-g-18)/d.length,l=Math.min(24,e-2);d.forEach((r,i)=>{const a=g+i*e+(e-l)/2,b=y(r.nb_trajets);x.fillStyle=css("--s1");x.beginPath();x.roundRect(a,b,l,bas-b,[4,4,0,0]);x.fill();
  const hr=r.debut.slice(11,16);if(hr.endsWith(":00")){x.fillStyle=css("--ink2");x.textAlign="center";x.fillText(+hr.slice(0,2)+" h",a+l/2,h-6)}
  hits.bars.push([a+l/2,null,e/2,`<b>${hr} à ${r.fin.slice(11,16)}</b><br>${r.nb_trajets} trajets<br>${f(r.ca_mad)} MAD<br>durée moyenne ${f(r.duree_moy_s/60)} min`])})}

const deficit=r=>+(/solde (-?\d+)/.exec(r.motif)||[0,0])[1];      // les stations les plus vides d'abord
const lieu=i=>i=="DEPOT"?"Dépôt":`${i}<small>${esc(st[i]?.district)}</small>`;
// Explique en une phrase la forme du graphe, et renvoie les stations à nommer
function lecture(E,S){const noms=new Set(),dep={};E.forEach(e=>dep[e[0]]=(dep[e[0]]||0)+1);
 const[src,nb]=Object.entries(dep).sort((a,b)=>b[1]-a[1])[0],tri=[...E].sort((a,b)=>b[2]-a[2]),med=tri[E.length>>1][2],forts=tri.filter(e=>e[2]>10*med);
 const pend=E.filter(e=>[S[e[0]].zone_type,S[e[1]].zone_type].sort().join()=="centre_affaires,residentiel").length;let t;
 if(nb>E.length/2){noms.add(src);t=`<b>Un éventail :</b> ${nb} des ${E.length} liaisons partent de <b>${src}</b>. Les vélos la quittent et reviennent rarement.`}
 else if(forts.length){forts.forEach(e=>{noms.add(e[0]);noms.add(e[1])});t=`<b>Une boucle :</b> les touristes tournent entre ${[...noms].sort().map(i=>`<b>${i}</b>`).join(", ")}. Au moins ${f(forts.at(-1)[2])} trajets par côté, contre ${med} pour une liaison ordinaire.`}
 else t=`<b>Des trajets domicile-travail :</b> ${pend} des ${E.length} liaisons relient un quartier résidentiel et un centre d'affaires.`;
 $("lecture").innerHTML=t;return noms}
function barres(l){const m=Math.max(...l.map(a=>a[1]),1);return l.map((a,i)=>`<span>${esc(a[0])}</span><div><i class="${a[2]?"pale":""}" style="width:${70*a[1]/m}%"></i>${f(a[1])}</div>`).join("")}

function dessGraph(){const[x,w,h]=ctx("graph");hits.graph=[];if(!graph||!st)return;const S={};graph.sommets.filter(s=>s.city==ville).forEach(s=>S[s.id]=s);
 const E=graph.aretes[ville]||[],me=Math.max(...E.map(e=>e[2])),mp=Math.max(...Object.values(S).map(s=>s.pagerank));
 x.strokeStyle=css("--ink2");x.fillStyle=css("--ink2");
 for(const[a,b,n]of E){const[p,q]=pos(st[a],w,h),[r,s]=pos(st[b],w,h),an=Math.atan2(s-q,r-p),k=n/me,R=4+9*(S[b].pagerank/mp)**2;x.globalAlpha=.25+.45*k;x.lineWidth=.8+4*k;x.beginPath();x.moveTo(p,q);x.lineTo(r,s);x.stroke();
  const u=r-R*Math.cos(an),v=s-R*Math.sin(an),z=6+4*k;x.beginPath();x.moveTo(u,v);x.lineTo(u-z*Math.cos(an-.4),v-z*Math.sin(an-.4));x.lineTo(u-z*Math.cos(an+.4),v-z*Math.sin(an+.4));x.fill()}
 x.globalAlpha=1;const L=Object.values(S).sort((a,b)=>b.pagerank-a.pagerank);
 for(const s of L){const[a,b]=pos(st[s.id],w,h),R=4+9*(s.pagerank/mp)**2;x.fillStyle=css("--s1");x.strokeStyle=css("--surf");x.lineWidth=2;x.beginPath();x.arc(a,b,R,0,7);x.fill();x.stroke();
  hits.graph.push([a,b,Math.max(12,R),`<b>${s.id}</b> (${ZONE[s.zone_type]})<br>PageRank ${s.pagerank.toFixed(2)}<br>${f(s.arrivees)} arrivées, ${f(s.departs)} départs`])}
 const noms=lecture(E,S);noms.add(L[0].id);for(const i of noms){const[a,b]=pos(st[i],w,h);etiq(x,i,a,b-14,w)}
 $("recos").innerHTML=graph.recos.filter(r=>r.city==ville).sort((a,b)=>deficit(a)-deficit(b)||b.nb_velos-a.nb_velos).slice(0,8).map(r=>`<tr title="${esc(r.motif)}"><td>${PER[r.period]}</td><td>${lieu(r.source)}</td><td>${lieu(r.cible)}</td><td class="num"><b>${r.nb_velos}</b></td></tr>`).join("")||`<tr><td colspan="4">Aucune station au-dessus des seuils dans cette ville.</td></tr>`}

for(const id of["map","bars","graph"]){const c=$(id),t=$("tip");c.onmousemove=e=>{const r=c.getBoundingClientRect(),X=e.clientX-r.left,Y=e.clientY-r.top;let m=null,md=1e9;
 for(const q of hits[id]){const d=q[1]==null?Math.abs(X-q[0]):Math.hypot(X-q[0],Y-q[1]);if(d<=q[2]&&d<md){m=q;md=d}}
 if(m){t.innerHTML=m[3];t.style.display="block";t.style.left=Math.min(innerWidth-220,e.clientX+14)+"px";t.style.top=(e.clientY+14)+"px"}else t.style.display="none"};c.onmouseleave=()=>t.style.display="none"}

async function direct(){try{const d=await get("/api/direct?depuis="+seq);if(d.seq<seq)seq=0;const t=performance.now();
 d.events.forEach((e,i)=>{const t0=t+i*1000/Math.max(1,d.events.length);if(e.c==ville&&st[e.a]){if(e.s=="ENDED"&&e.a!=e.b)vols.push({a:st[e.a],b:st[e.b],c:COUL[e.v],t0});if(e.s=="FAULT_REPORTED")alertes.push({a:st[e.a],t0})}feed.unshift(e)});
 seq=d.seq||0;if(vols.length>150)vols=vols.slice(-150);feed=feed.slice(0,5);
 $("feed").innerHTML=feed.map(e=>`<tr><td>${e.t.slice(11,16)}</td><td>${e.c}</td><td>${ACTION[e.s]}</td><td>${e.a}</td></tr>`).join("")||`<tr><td colspan="4">En attente d'événements…</td></tr>`;
 $("nk").textContent=f(d.lus);$("qk").textContent=`événements, ${d.debit.toFixed(0)} par seconde`;$("flux").classList.toggle("fige",d.debit==0);
 charge=lusAvant!==null&&d.lus-lusAvant>200;lusAvant=d.lus;      // au démarrage, le serveur relit tout Kafka
 $("etat").className="etat"+(d.kafka&&d.debit>0&&!charge?" ok":"");
 $("etat").innerHTML=`<i></i><span><b>${!d.kafka?"Kafka injoignable":charge?"Lecture de l'historique…":d.debit>0?"En direct":"Flux arrêté"}</b>${d.heure?`<br>Heure simulée ${d.heure.slice(11,16).replace(":"," h ")}`:""}</span>`;
 vide=d.vides[0];if(vide)$("vide").innerHTML=`<div class="gros">${vide.id}</div><p>${esc(st[vide.id]?.district)}, ${st[vide.id]?.city}. Il faut y apporter des vélos.</p><div class="barres">${barres([["Départs",vide.departs],["Arrivées",vide.arrivees]])}</div>`;
 $("pannes").innerHTML=barres(d.pannes.slice(0,4).map((p,i)=>[p[0],p[1],i>0]));
 }catch(e){$("etat").textContent="Serveur injoignable";$("flux").classList.add("fige")}setTimeout(direct,1000)}
async function lent(){try{const[s,g,r,x]=await Promise.all(["status","gold","graph","graphx"].map(n=>get("/api/"+n)));
 if(s&&s.bronze){const v=s.silver;$("nb").textContent=f(s.bronze.lignes);$("ns").textContent=f(v.lignes-v.doublons-v.retards);
  $("ds").textContent=`${f(v.doublons)} doublons et ${f(v.retards)} événements trop en retard ont été écartés.`;
  const arret=Date.now()/1000-s.maj>30;$("qb").textContent=arret?"événements copiés (Spark à l'arrêt)":"événements copiés"}
 if(g){gold=g;$("ng").textContent=f(g.totaux.reduce((a,r)=>a+r.ca_mad,0));$("qg").textContent="MAD de chiffre d'affaires";
  dessVilles();
  $("sess").textContent=`${f(g.sessions.nb)} sessions d'usagers (fermées après 5 min sans activité), dont ${f(g.sessions.nb_multi)} avec plusieurs événements.`;dessBars()}
 if(r){graph=r;$("nr").textContent=f(r.controle.reduce((a,c)=>a+c.aretes,0));$("qr").textContent=`liaisons entre ${f(r.sommets.length)} stations`;
  $("seuil").textContent=`Stations dont l'écart dépasse ${r.seuils.ratio*100} % de la capacité et ${r.seuils.solde} vélos.`;
  $("scen").innerHTML=r.scenarios.map(a=>`<tr><td><span class="puce ${a.ok?"":"non"}">${a.ok?"✓ Retrouvée":"✗ Non"}</span></td><td>${esc(a.nom)}<small>${esc(a.detail)}</small></td></tr>`).join("");dessGraph()}
 if(x){const ok=x.comparaison.ecart_max_pagerank<1e-6,sec=v=>v==null?"–":v.toFixed(1).replace(".",",")+" s";$("gx").innerHTML=`<table><tr><td>Même résultat que GraphFrames ?</td><td class="num"><span class="puce ${ok?"":"non"}">${ok?"✓ Oui":"✗ Non"}</span></td></tr><tr><td>Station la plus importante</td><td class="num">${x.top[0].id}</td></tr><tr><td>Réseaux séparés (un par ville)</td><td class="num">${x.composantes.length}</td></tr><tr><td>Temps de GraphX (Scala, 2 workers)</td><td class="num">${sec(x.t_pagerank)}</td></tr><tr><td>Temps de GraphFrames (Python)</td><td class="num">${sec(r?.t_pagerank)}</td></tr></table>`}
 }catch(e){console.error(e)}setTimeout(lent,5000)}
(async()=>{(await get("/api/stations")).forEach(s=>{st[s.station_id]=s;(parVille[s.city]??=[]).push(s)});
 for(const v in parVille){const p=parVille[v],o=p.map(s=>s.lon),a=p.map(s=>s.lat);bornes[v]=[Math.min(...o),Math.max(...o),Math.min(...a),Math.max(...a)]}
 maj();requestAnimationFrame(boucle);direct();lent();addEventListener("resize",maj)})();
