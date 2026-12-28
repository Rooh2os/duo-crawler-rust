use anyhow::Result;
use serde_json::Value;

use crate::db::Db;

pub fn export_csv(db: &Db) -> Result<String> {
    let edges = db.all_edges_for_export()?;
    let mut wtr = csv::Writer::from_writer(vec![]);
    wtr.write_record(["source", "target"])?;
    for (s, t) in edges {
        wtr.write_record([s, t])?;
    }
    let data = String::from_utf8(wtr.into_inner()?)?;
    Ok(data)
}

pub fn export_json(db: &Db) -> Result<String> {
    let users = db.all_users_for_export()?;
    let edges = db.all_edges_for_export()?;
    let edges: Vec<Value> = edges.into_iter().map(|(s,t)| serde_json::json!({"source":s,"target":t})).collect();
    let v = serde_json::json!({ "users": users, "edges": edges });
    Ok(serde_json::to_string_pretty(&v)?)
}

pub fn export_graphml(db: &Db) -> Result<String> {
    let users = db.all_users_for_export()?;
    let edges = db.all_edges_for_export()?;
    let mut out = String::new();
    out.push_str(r#"<?xml version="1.0" encoding="UTF-8"?>"#);
    out.push('\n');
    out.push_str(r#"<graphml xmlns="http://graphml.graphdrawing.org/xmlns">"#);
    out.push('\n');
    for key in ["user_id","display_name","total_xp","streak","learning_language","crawled","discovered_depth"] {
        let kind = match key { "total_xp"|"streak"|"discovered_depth" => "int", "crawled" => "boolean", _ => "string" };
        out.push_str(&format!(r#"  <key id="{k}" for="node" attr.name="{k}" attr.type="{kind}"/>"#, k=key, kind=kind));
        out.push('\n');
    }
    out.push_str("  <graph edgedefault=\"directed\">\n");
    for u in &users {
        let id = xml_escape(u.get("username").and_then(|v| v.as_str()).unwrap_or(""));
        out.push_str(&format!("    <node id=\"{}\">\n", id));
        for key in ["user_id","display_name","total_xp","streak","learning_language","crawled","discovered_depth"] {
            if let Some(val) = u.get(key) {
                if val.is_null() { continue; }
                let s = match val {
                    Value::String(s) => xml_escape(s),
                    Value::Bool(b) => b.to_string(),
                    Value::Number(n) => n.to_string(),
                    _ => xml_escape(&val.to_string()),
                };
                out.push_str(&format!("      <data key=\"{}\">{}</data>\n", key, s));
            }
        }
        out.push_str("    </node>\n");
    }
    for (i, (s,t)) in edges.iter().enumerate() {
        out.push_str(&format!("    <edge id=\"e{}\" source=\"{}\" target=\"{}\"/>\n", i, xml_escape(s), xml_escape(t)));
    }
    out.push_str("  </graph>\n</graphml>\n");
    Ok(out)
}

pub fn export_gexf(db: &Db) -> Result<String> {
    let users = db.all_users_for_export()?;
    let edges = db.all_edges_for_export()?;
    let mut out = String::new();
    out.push_str(r#"<?xml version="1.0" encoding="UTF-8"?>"#);
    out.push('\n');
    out.push_str(r#"<gexf xmlns="http://www.gexf.net/1.2draft" version="1.2">"#);
    out.push('\n');
    out.push_str(r#"  <graph mode="static" defaultedgetype="directed">"#);
    out.push('\n');
    out.push_str("    <attributes class=\"node\">\n");
    out.push_str("      <attribute id=\"0\" title=\"user_id\" type=\"string\"/>\n");
    out.push_str("      <attribute id=\"1\" title=\"display_name\" type=\"string\"/>\n");
    out.push_str("      <attribute id=\"2\" title=\"total_xp\" type=\"long\"/>\n");
    out.push_str("      <attribute id=\"3\" title=\"streak\" type=\"long\"/>\n");
    out.push_str("      <attribute id=\"4\" title=\"learning_language\" type=\"string\"/>\n");
    out.push_str("      <attribute id=\"5\" title=\"crawled\" type=\"boolean\"/>\n");
    out.push_str("      <attribute id=\"6\" title=\"discovered_depth\" type=\"long\"/>\n");
    out.push_str("    </attributes>\n");
    out.push_str("    <nodes>\n");
    for u in &users {
        let name = u.get("username").and_then(|v| v.as_str()).unwrap_or("");
        let label = u.get("display_name").and_then(|v| v.as_str()).unwrap_or(name);
        out.push_str(&format!("      <node id=\"{}\" label=\"{}\">\n", xml_escape(name), xml_escape(label)));
        out.push_str("        <attvalues>\n");
        att(&mut out, "0", u.get("user_id"));
        att(&mut out, "1", u.get("display_name"));
        att(&mut out, "2", u.get("total_xp"));
        att(&mut out, "3", u.get("streak"));
        att(&mut out, "4", u.get("learning_language"));
        att(&mut out, "5", u.get("crawled"));
        att(&mut out, "6", u.get("discovered_depth"));
        out.push_str("        </attvalues>\n");
        out.push_str("      </node>\n");
    }
    out.push_str("    </nodes>\n    <edges>\n");
    for (i, (s,t)) in edges.iter().enumerate() {
        out.push_str(&format!("      <edge id=\"{}\" source=\"{}\" target=\"{}\"/>\n", i, xml_escape(s), xml_escape(t)));
    }
    out.push_str("    </edges>\n  </graph>\n</gexf>\n");
    Ok(out)
}

fn att(out: &mut String, id: &str, v: Option<&Value>) {
    let Some(v) = v else { return; };
    if v.is_null() { return; }
    let s = match v {
        Value::String(s) => xml_escape(s),
        Value::Bool(b) => if *b { "true".into() } else { "false".into() },
        Value::Number(n) => n.to_string(),
        _ => xml_escape(&v.to_string()),
    };
    out.push_str(&format!("          <attvalue for=\"{}\" value=\"{}\"/>\n", id, s));
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;").replace('\'', "&apos;")
}

pub fn export_html_map(db: &Db, limit: usize) -> Result<String> {
    let users_all = db.all_users_for_export()?;
    let edges_all = db.all_edges_for_export()?;
    // limit nodes for browser sanity
    let mut users = users_all;
    if users.len() > limit {
        users.truncate(limit);
    }
    let allowed: std::collections::HashSet<String> = users
        .iter()
        .filter_map(|u| u.get("username").and_then(|v| v.as_str()).map(|s| s.to_lowercase()))
        .collect();
    let edges: Vec<(String, String)> = edges_all
        .into_iter()
        .filter(|(s, t)| allowed.contains(&s.to_lowercase()) && allowed.contains(&t.to_lowercase()))
        .collect();
    let nodes_json = js_json_safe(&users)?;
    let links_vec: Vec<Value> = edges
        .iter()
        .map(|(s, t)| serde_json::json!({"source": s, "target": t}))
        .collect();
    let edges_json = js_json_safe(&links_vec)?;
    let node_count = users.len();
    let edge_count = edges.len();
    let mut html = String::new();
    html.push_str("<!doctype html><html><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">");
    html.push_str("<title>Duolingo Follower Map</title><style>");
    html.push_str("body{margin:0;font-family:system-ui;background:#0b1020;color:#e7ecff}");
    html.push_str("#top{padding:12px 16px;border-bottom:1px solid #26304f;background:#121933;position:sticky;top:0}");
    html.push_str("#graph{width:100vw;height:calc(100vh - 58px);display:block}.muted{color:#9aa6d1;font-size:13px}");
    html.push_str("</style></head><body>");
    html.push_str(&format!(
        "<div id=\"top\"><strong>Duolingo Follower Map</strong> <span class=\"muted\">({} nodes, {} edges) — drag nodes, scroll to zoom</span></div>",
        node_count, edge_count
    ));
    html.push_str("<canvas id=\"graph\"></canvas><script>");
    html.push_str("const nodes = ");
    html.push_str(&nodes_json);
    html.push_str(".map(n=>({id:n.username,label:n.display_name||n.username,xp:n.total_xp||0,streak:n.streak||0,crawled:!!n.crawled}));");
    html.push_str("const links = ");
    html.push_str(&edges_json);
    html.push_str(";");
    html.push_str(r##"
const canvas=document.getElementById('graph');
const ctx=canvas.getContext('2d');
let w=0,h=0,dpr=window.devicePixelRatio||1;
let ox=0,oy=0,scale=1,drag=null,pan=null;
const byId=new Map(nodes.map(n=>[(n.id||'').toLowerCase(),n]));
for(let i=0;i<nodes.length;i++){
  const n=nodes[i], a=i*2.399963229728653, r=Math.sqrt(i+1)*38;
  n.x=Math.cos(a)*r; n.y=Math.sin(a)*r; n.vx=0; n.vy=0; n._cx=0; n._cy=0;
}
const L=links.map(l=>({s:byId.get((l.source||'').toLowerCase()), t:byId.get((l.target||'').toLowerCase())})).filter(l=>l.s&&l.t);
const CELL=140, CELL2=CELL*CELL;
const grid=new Map();
function tick(a){
  grid.clear();
  for(const n of nodes){
    n._cx=Math.floor(n.x/CELL); n._cy=Math.floor(n.y/CELL);
    const k=n._cx+','+n._cy; let arr=grid.get(k); if(!arr){arr=[];grid.set(k,arr);} arr.push(n);
  }
  for(const n of nodes){
    let fx=0,fy=0;
    for(let dx=-1;dx<=1;dx++) for(let dy=-1;dy<=1;dy++){
      const arr=grid.get((n._cx+dx)+','+(n._cy+dy)); if(!arr) continue;
      for(const o of arr){
        if(o===n) continue;
        const ddx=n.x-o.x, ddy=n.y-o.y, d2=ddx*ddx+ddy*ddy;
        if(d2>CELL2) continue;
        const d=Math.sqrt(d2)+0.01;
        const mag=Math.min(3.5, 900/(d+4));
        fx+=ddx/d*mag; fy+=ddy/d*mag;
      }
    }
    n.vx+=fx*a; n.vy+=fy*a;
  }
  for(const l of L){
    let dx=l.t.x-l.s.x, dy=l.t.y-l.s.y;
    const d=Math.sqrt(dx*dx+dy*dy)+0.01;
    const f=(d-110)*0.0035*a;
    const fx=dx/d*f, fy=dy/d*f;
    l.s.vx+=fx; l.s.vy+=fy; l.t.vx-=fx; l.t.vy-=fy;
  }
  for(const n of nodes){
    n.vx=(n.vx - n.x*0.00035)*0.86;
    n.vy=(n.vy - n.y*0.00035)*0.86;
    if(drag===n){ n.vx=0; n.vy=0; continue; }
    n.x+=n.vx*a; n.y+=n.vy*a;
  }
}
function draw(){
  ctx.save();
  ctx.setTransform(dpr,0,0,dpr,0,0);
  ctx.clearRect(0,0,w,h);
  ctx.translate(w/2+ox,h/2+oy);
  ctx.scale(scale,scale);
  ctx.beginPath();
  for(const l of L){ ctx.moveTo(l.s.x,l.s.y); ctx.lineTo(l.t.x,l.t.y); }
  ctx.strokeStyle='rgba(130,160,255,0.25)';
  ctx.lineWidth=1/scale;
  ctx.stroke();
  const crawled=[], fresh=[];
  for(const n of nodes) (n.crawled?crawled:fresh).push(n);
  for(const [list,color] of [[fresh,'#7aa2ff'],[crawled,'#7cf2a6']]){
    if(!list.length) continue;
    ctx.beginPath();
    for(const n of list){
      const r=Math.max(3,Math.min(12,3+Math.log10((n.xp||1)+1)));
      ctx.moveTo(n.x+r,n.y);
      ctx.arc(n.x,n.y,r,0,Math.PI*2);
    }
    ctx.fillStyle=color;
    ctx.fill();
  }
  if(scale>=0.6){
    ctx.fillStyle='#e7ecff';
    ctx.font='10px system-ui';
    const maxLabels=nodes.length>2500?1500:nodes.length;
    for(let i=0;i<maxLabels;i++){
      const n=nodes[i];
      if(scale<0.8 && !n.crawled) continue;
      ctx.fillText(n.label||n.id, n.x+8, n.y+3);
    }
  }
  ctx.restore();
}
let alpha=1, simRunning=false, lastT=0;
function frame(t){
  if(!simRunning) return;
  const dt=Math.min(2,(t-lastT)/16.67)||1; lastT=t;
  tick(alpha*dt);
  draw();
  alpha*=0.985;
  if(alpha>0.02){ requestAnimationFrame(frame); }
  else { simRunning=false; }
}
function startSim(){ if(simRunning) return; simRunning=true; lastT=performance.now(); requestAnimationFrame(frame); }
function wake(){ if(alpha<0.05) alpha=0.3; if(!simRunning) startSim(); }
function resize(){
  w=canvas.clientWidth; h=canvas.clientHeight;
  canvas.width=Math.max(1,w*dpr); canvas.height=Math.max(1,h*dpr);
  draw();
}
window.addEventListener('resize',resize);
function toWorld(x,y){return {x:(x-w/2-ox)/scale, y:(y-h/2-oy)/scale};}
function pick(x,y){
  let p=toWorld(x,y);
  for(let i=nodes.length-1;i>=0;i--){
    let n=nodes[i], dx=p.x-n.x, dy=p.y-n.y;
    if(dx*dx+dy*dy<120) return n;
  }
  return null;
}
canvas.addEventListener('mousedown',e=>{
  const r=canvas.getBoundingClientRect();
  const x=e.clientX-r.left, y=e.clientY-r.top;
  const n=pick(x,y);
  if(n){ drag=n; wake(); } else { pan={x:e.clientX,y:e.clientY,ox,oy}; }
});
window.addEventListener('mousemove',e=>{
  if(drag){
    const r=canvas.getBoundingClientRect();
    const p=toWorld(e.clientX-r.left,e.clientY-r.top);
    drag.x=p.x; drag.y=p.y; if(!simRunning) draw();
  } else if(pan){
    ox=pan.ox+(e.clientX-pan.x); oy=pan.oy+(e.clientY-pan.y);
    if(!simRunning) draw();
  }
});
window.addEventListener('mouseup',()=>{drag=null; pan=null; if(alpha<0.05){alpha=0.25; startSim();}});
canvas.addEventListener('wheel',e=>{
  e.preventDefault();
  const k=Math.exp(-e.deltaY*0.001);
  scale=Math.max(0.05,Math.min(8,scale*k));
  if(!simRunning) draw();
},{passive:false});
resize();
startSim();
"##);
    html.push_str("</script></body></html>");
    Ok(html)
}

fn js_json_safe<T: serde::Serialize>(v: &T) -> Result<String> {
    // Prevent a value containing `</script>` from terminating the inline script.
    Ok(serde_json::to_string(v)?.replace('<', "\\u003c"))
}
