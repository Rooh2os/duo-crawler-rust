use anyhow::Result;
use serde::Serialize;
use std::io::Write;

use crate::db::{Db, ExportUser};
use crate::json_util::{push_i64, push_json_str};

fn write_xml_escaped<W: Write>(out: &mut W, s: &str) -> Result<()> {
    let bytes = s.as_bytes();
    let mut start = 0usize;
    for (i, b) in bytes.iter().enumerate() {
        let esc = match b {
            b'&' => Some("&amp;"),
            b'<' => Some("&lt;"),
            b'>' => Some("&gt;"),
            b'"' => Some("&quot;"),
            b'\'' => Some("&apos;"),
            _ => None,
        };
        if let Some(e) = esc {
            if i > start {
                out.write_all(&bytes[start..i])?;
            }
            out.write_all(e.as_bytes())?;
            start = i + 1;
        }
    }
    if start < bytes.len() {
        out.write_all(&bytes[start..])?;
    }
    Ok(())
}

pub fn write_csv<W: Write>(db: &Db, out: &mut W) -> Result<()> {
    let mut wtr = csv::Writer::from_writer(out);
    wtr.write_record(["source", "target"])?;
    db.for_each_export_edge(&mut |s, t| {
        wtr.write_record([s, t])?;
        Ok(())
    })?;
    wtr.flush()?;
    Ok(())
}

pub fn write_json<W: Write>(db: &Db, out: &mut W) -> Result<()> {
    // Accumulate into a large local byte buffer and emit it in big chunks.
    // This avoids millions of tiny `Write` calls/formatting trampolines while
    // keeping memory use bounded regardless of database size.
    const FLUSH_AT: usize = 512 * 1024;
    let mut b: Vec<u8> = Vec::with_capacity(FLUSH_AT + 32 * 1024);
    b.extend_from_slice(b"{\"users\":[");
    let mut first = true;
    db.for_each_export_user(None, &mut |u: &ExportUser| {
        if !first {
            b.push(b',');
        }
        first = false;
        b.extend_from_slice(b"{\"username\":");
        push_json_str(&mut b, &u.username);
        b.extend_from_slice(b",\"user_id\":");
        match u.user_id.as_deref() {
            Some(v) => push_json_str(&mut b, v),
            None => b.extend_from_slice(b"null"),
        }
        b.extend_from_slice(b",\"display_name\":");
        match u.display_name.as_deref() {
            Some(v) => push_json_str(&mut b, v),
            None => b.extend_from_slice(b"null"),
        }
        b.extend_from_slice(b",\"bio\":");
        match u.bio.as_deref() {
            Some(v) => push_json_str(&mut b, v),
            None => b.extend_from_slice(b"null"),
        }
        b.extend_from_slice(b",\"total_xp\":");
        push_i64(&mut b, u.total_xp);
        b.extend_from_slice(b",\"streak\":");
        push_i64(&mut b, u.streak);
        b.extend_from_slice(b",\"learning_language\":");
        match u.learning_language.as_deref() {
            Some(v) => push_json_str(&mut b, v),
            None => b.extend_from_slice(b"null"),
        }
        b.extend_from_slice(if u.has_plus { b",\"has_plus\":true" } else { b",\"has_plus\":false" });
        b.extend_from_slice(b",\"picture\":");
        match u.picture.as_deref() {
            Some(v) => push_json_str(&mut b, v),
            None => b.extend_from_slice(b"null"),
        }
        b.extend_from_slice(if u.crawled { b",\"crawled\":true" } else { b",\"crawled\":false" });
        match u.discovered_depth {
            Some(d) => {
                b.extend_from_slice(b",\"discovered_depth\":");
                push_i64(&mut b, d);
            }
            None => b.extend_from_slice(b",\"discovered_depth\":null"),
        }
        b.push(b'}');
        if b.len() >= FLUSH_AT {
            out.write_all(&b)?;
            b.clear();
        }
        Ok(())
    })?;
    b.extend_from_slice(b"],\"edges\":[");
    let mut first = true;
    db.for_each_export_edge(&mut |s, t| {
        if !first {
            b.push(b',');
        }
        first = false;
        b.extend_from_slice(b"{\"source\":");
        push_json_str(&mut b, s);
        b.extend_from_slice(b",\"target\":");
        push_json_str(&mut b, t);
        b.push(b'}');
        if b.len() >= FLUSH_AT {
            out.write_all(&b)?;
            b.clear();
        }
        Ok(())
    })?;
    b.extend_from_slice(b"]}");
    out.write_all(&b)?;
    Ok(())
}

fn write_graphml_field<W: Write>(out: &mut W, key: &str, val: Option<&str>) -> Result<()> {
    if let Some(v) = val {
        write!(out, "      <data key=\"{}\">", key)?;
        write_xml_escaped(out, v)?;
        out.write_all(b"</data>\n")?;
    }
    Ok(())
}

pub fn write_graphml<W: Write>(db: &Db, out: &mut W) -> Result<()> {
    out.write_all(br#"<?xml version="1.0" encoding="UTF-8"?>"#)?;
    out.write_all(b"\n")?;
    out.write_all(br#"<graphml xmlns="http://graphml.graphdrawing.org/xmlns">"#)?;
    out.write_all(b"\n")?;
    for key in ["user_id", "display_name", "total_xp", "streak", "learning_language", "crawled", "discovered_depth"] {
        let kind = match key {
            "total_xp" | "streak" | "discovered_depth" => "int",
            "crawled" => "boolean",
            _ => "string",
        };
        write!(out, "  <key id=\"{}\" for=\"node\" attr.name=\"{}\" attr.type=\"{}\"/>\n", key, key, kind)?;
    }
    out.write_all(b"  <graph edgedefault=\"directed\">\n")?;
    db.for_each_export_user(None, &mut |u| {
        out.write_all(b"    <node id=\"")?;
        write_xml_escaped(out, &u.username)?;
        out.write_all(b"\">\n")?;
        write_graphml_field(out, "user_id", u.user_id.as_deref())?;
        write_graphml_field(out, "display_name", u.display_name.as_deref())?;
        // numeric/boolean fields always present
        write!(out, "      <data key=\"total_xp\">{}</data>\n", u.total_xp)?;
        write!(out, "      <data key=\"streak\">{}</data>\n", u.streak)?;
        write_graphml_field(out, "learning_language", u.learning_language.as_deref())?;
        write!(out, "      <data key=\"crawled\">{}</data>\n", u.crawled)?;
        if let Some(d) = u.discovered_depth {
            write!(out, "      <data key=\"discovered_depth\">{}</data>\n", d)?;
        }
        out.write_all(b"    </node>\n")?;
        Ok(())
    })?;
    let mut idx = 0usize;
    db.for_each_export_edge(&mut |s, t| {
        write!(out, "    <edge id=\"e{}\" source=\"", idx)?;
        write_xml_escaped(out, s)?;
        out.write_all(b"\" target=\"")?;
        write_xml_escaped(out, t)?;
        out.write_all(b"\"/>\n")?;
        idx += 1;
        Ok(())
    })?;
    out.write_all(b"  </graph>\n</graphml>\n")?;
    Ok(())
}

fn gexf_att_str<W: Write>(out: &mut W, id: &str, v: Option<&str>) -> Result<()> {
    if let Some(v) = v {
        write!(out, "          <attvalue for=\"{}\" value=\"", id)?;
        write_xml_escaped(out, v)?;
        out.write_all(b"\"/>\n")?;
    }
    Ok(())
}

pub fn write_gexf<W: Write>(db: &Db, out: &mut W) -> Result<()> {
    out.write_all(br#"<?xml version="1.0" encoding="UTF-8"?>"#)?;
    out.write_all(b"\n")?;
    out.write_all(br#"<gexf xmlns="http://www.gexf.net/1.2draft" version="1.2">"#)?;
    out.write_all(b"\n")?;
    out.write_all(b"  <graph mode=\"static\" defaultedgetype=\"directed\">\n")?;
    out.write_all(b"    <attributes class=\"node\">\n")?;
    out.write_all(b"      <attribute id=\"0\" title=\"user_id\" type=\"string\"/>\n")?;
    out.write_all(b"      <attribute id=\"1\" title=\"display_name\" type=\"string\"/>\n")?;
    out.write_all(b"      <attribute id=\"2\" title=\"total_xp\" type=\"long\"/>\n")?;
    out.write_all(b"      <attribute id=\"3\" title=\"streak\" type=\"long\"/>\n")?;
    out.write_all(b"      <attribute id=\"4\" title=\"learning_language\" type=\"string\"/>\n")?;
    out.write_all(b"      <attribute id=\"5\" title=\"crawled\" type=\"boolean\"/>\n")?;
    out.write_all(b"      <attribute id=\"6\" title=\"discovered_depth\" type=\"long\"/>\n")?;
    out.write_all(b"    </attributes>\n")?;
    out.write_all(b"    <nodes>\n")?;
    db.for_each_export_user(None, &mut |u| {
        let label = u.display_name.as_deref().unwrap_or(&u.username);
        out.write_all(b"      <node id=\"")?;
        write_xml_escaped(out, &u.username)?;
        out.write_all(b"\" label=\"")?;
        write_xml_escaped(out, label)?;
        out.write_all(b"\">\n        <attvalues>\n")?;
        gexf_att_str(out, "0", u.user_id.as_deref())?;
        gexf_att_str(out, "1", u.display_name.as_deref())?;
        write!(out, "          <attvalue for=\"2\" value=\"{}\"/>\n", u.total_xp)?;
        write!(out, "          <attvalue for=\"3\" value=\"{}\"/>\n", u.streak)?;
        gexf_att_str(out, "4", u.learning_language.as_deref())?;
        write!(out, "          <attvalue for=\"5\" value=\"{}\"/>\n", u.crawled)?;
        if let Some(d) = u.discovered_depth {
            write!(out, "          <attvalue for=\"6\" value=\"{}\"/>\n", d)?;
        }
        out.write_all(b"        </attvalues>\n      </node>\n")?;
        Ok(())
    })?;
    out.write_all(b"    </nodes>\n    <edges>\n")?;
    let mut idx = 0usize;
    db.for_each_export_edge(&mut |s, t| {
        write!(out, "      <edge id=\"{}\" source=\"", idx)?;
        write_xml_escaped(out, s)?;
        out.write_all(b"\" target=\"")?;
        write_xml_escaped(out, t)?;
        out.write_all(b"\"/>\n")?;
        idx += 1;
        Ok(())
    })?;
    out.write_all(b"    </edges>\n  </graph>\n</gexf>\n")?;
    Ok(())
}

#[derive(Serialize, Clone)]
struct MapNode {
    username: String,
    display_name: Option<String>,
    total_xp: i64,
    streak: i64,
    crawled: bool,
}

#[derive(Serialize)]
struct MapLink {
    source: String,
    target: String,
}

pub fn write_html_map<W: Write>(db: &Db, limit: usize, out: &mut W) -> Result<()> {
    let mut nodes: Vec<MapNode> = Vec::new();
    db.for_each_export_user(Some(limit), &mut |u| {
        nodes.push(MapNode {
            username: u.username.clone(),
            display_name: u.display_name.clone(),
            total_xp: u.total_xp,
            streak: u.streak,
            crawled: u.crawled,
        });
        Ok(())
    })?;
    let names: Vec<String> = nodes.iter().map(|n| n.username.clone()).collect();
    let mut links: Vec<MapLink> = Vec::new();
    db.for_each_export_edge_within(&names, &mut |s, t| {
        links.push(MapLink { source: s.to_string(), target: t.to_string() });
        Ok(())
    })?;
    links.sort_by(|a, b| a.source.cmp(&b.source).then(a.target.cmp(&b.target)));
    links.dedup_by(|a, b| a.source == b.source && a.target == b.target);
    let nodes_json = js_json_safe(&nodes)?;
    let links_json = js_json_safe(&links)?;
    out.write_all(b"<!doctype html><html><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">")?;
    out.write_all(b"<title>Duolingo Follower Map</title><style>")?;
    out.write_all(b"body{margin:0;font-family:system-ui;background:#0b1020;color:#e7ecff}")?;
    out.write_all(b"#top{padding:12px 16px;border-bottom:1px solid #26304f;background:#121933;position:sticky;top:0}")?;
    out.write_all(b"#graph{width:100vw;height:calc(100vh - 58px);display:block}.muted{color:#9aa6d1;font-size:13px}")?;
    out.write_all(b"</style></head><body>")?;
    write!(out, "<div id=\"top\"><strong>Duolingo Follower Map</strong> <span class=\"muted\">({} nodes, {} edges) — drag nodes, scroll to zoom</span></div>", nodes.len(), links.len())?;
    out.write_all(b"<canvas id=\"graph\"></canvas><script>")?;
    out.write_all(b"const nodes = ")?;
    out.write_all(nodes_json.as_bytes())?;
    out.write_all(b".map(n=>({id:n.username,label:n.display_name||n.username,xp:n.total_xp||0,streak:n.streak||0,crawled:!!n.crawled}));")?;
    out.write_all(b"const links = ")?;
    out.write_all(links_json.as_bytes())?;
    out.write_all(b";")?;
    out.write_all(HTML_CANVAS_JS.as_bytes())?;
    out.write_all(b"</script></body></html>")?;
    Ok(())
}

const HTML_CANVAS_JS: &str = r##"const canvas=document.getElementById('graph');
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
startSim();"##;

fn js_json_safe<T: serde::Serialize>(v: &T) -> Result<String> {
    // Prevent a value containing `</script>` from terminating the inline script.
    Ok(serde_json::to_string(v)?.replace('<', "\\u003c"))
}

pub fn export_csv(db: &Db) -> Result<String> {
    let mut buf = Vec::new();
    write_csv(db, &mut buf)?;
    Ok(String::from_utf8(buf)?)
}

pub fn export_json(db: &Db) -> Result<String> {
    let mut buf = Vec::new();
    write_json(db, &mut buf)?;
    Ok(String::from_utf8(buf)?)
}

pub fn export_graphml(db: &Db) -> Result<String> {
    let mut buf = Vec::new();
    write_graphml(db, &mut buf)?;
    Ok(String::from_utf8(buf)?)
}

pub fn export_gexf(db: &Db) -> Result<String> {
    let mut buf = Vec::new();
    write_gexf(db, &mut buf)?;
    Ok(String::from_utf8(buf)?)
}

pub fn export_html_map(db: &Db, limit: usize) -> Result<String> {
    let mut buf = Vec::new();
    write_html_map(db, limit, &mut buf)?;
    Ok(String::from_utf8(buf)?)
}
