use anyhow::Result;
use serde_json::Value;
use std::collections::HashMap;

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
    let nodes_json = serde_json::to_string(&users)?;
    let edges_json = serde_json::to_string(
        &edges
            .iter()
            .map(|(s, t)| serde_json::json!({"source": s, "target": t}))
            .collect::<Vec<_>>(),
    )?;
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
const canvas=document.getElementById('graph');const ctx=canvas.getContext('2d');
let w,h,dpr=window.devicePixelRatio||1; let ox=0,oy=0,scale=1,drag=null,pan=null;
function resize(){w=canvas.clientWidth;h=canvas.clientHeight;canvas.width=w*dpr;canvas.height=h*dpr;ctx.setTransform(dpr,0,0,dpr,0,0);} window.addEventListener('resize',resize); resize();
const byId=new Map(nodes.map(n=>[(n.id||'').toLowerCase(),n]));
for(const n of nodes){n.x=(Math.random()-0.5)*800; n.y=(Math.random()-0.5)*800; n.vx=0; n.vy=0;}
const L=links.map(l=>({s:byId.get((l.source||'').toLowerCase()), t:byId.get((l.target||'').toLowerCase())})).filter(l=>l.s&&l.t);
function tick(){for(let i=0;i<nodes.length;i++){for(let j=i+1;j<nodes.length;j++){let a=nodes[i],b=nodes[j];let dx=a.x-b.x,dy=a.y-b.y;let d2=dx*dx+dy*dy+0.01;let f=1200/d2; a.vx+=dx*f; a.vy+=dy*f; b.vx-=dx*f; b.vy-=dy*f;}}}
 for(const l of L){let dx=l.t.x-l.s.x,dy=l.t.y-l.s.y;let d=Math.sqrt(dx*dx+dy*dy)+0.01;let f=(d-90)*0.003; let fx=dx/d*f,fy=dy/d*f; l.s.vx+=fx; l.s.vy+=fy; l.t.vx-=fx; l.t.vy-=fy;}
 for(const n of nodes){n.vx*=0.85; n.vy*=0.85; n.x+=n.vx; n.y+=n.vy; if(drag===n){n.vx=0;n.vy=0;}} }
function draw(){ctx.save(); ctx.clearRect(0,0,w,h); ctx.translate(w/2+ox,h/2+oy); ctx.scale(scale,scale);
 ctx.strokeStyle='rgba(130,160,255,0.25)'; ctx.lineWidth=1; for(const l of L){ctx.beginPath(); ctx.moveTo(l.s.x,l.s.y); ctx.lineTo(l.t.x,l.t.y); ctx.stroke();}
 for(const n of nodes){const r=Math.max(3,Math.min(12,3+Math.log10((n.xp||1)+1))); ctx.fillStyle=n.crawled?'#7cf2a6':'#7aa2ff'; ctx.beginPath(); ctx.arc(n.x,n.y,r,0,Math.PI*2); ctx.fill();}
 ctx.fillStyle='#e7ecff'; ctx.font='10px system-ui'; for(const n of nodes){ if(scale<0.7 && !n.crawled) continue; ctx.fillText(n.label||n.id, n.x+8, n.y+3);} ctx.restore();}
function frame(){for(let i=0;i<2;i++) tick(); draw(); requestAnimationFrame(frame);} frame();
function toWorld(x,y){return {x:(x-w/2-ox)/scale, y:(y-h/2-oy)/scale};}
function pick(x,y){let p=toWorld(x,y); for(let i=nodes.length-1;i>=0;i--){let n=nodes[i]; let dx=p.x-n.x,dy=p.y-n.y; if(dx*dx+dy*dy<120) return n;} return null;}
canvas.addEventListener('mousedown',e=>{const r=canvas.getBoundingClientRect(); const x=e.clientX-r.left,y=e.clientY-r.top; let n=pick(x,y); if(n){drag=n;} else {pan={x:e.clientX,y:e.clientY,ox,oy};}});
window.addEventListener('mousemove',e=>{if(drag){const r=canvas.getBoundingClientRect(); const p=toWorld(e.clientX-r.left,e.clientY-r.top); drag.x=p.x; drag.y=p.y;} else if(pan){ox=pan.ox+(e.clientX-pan.x); oy=pan.oy+(e.clientY-pan.y);}});
window.addEventListener('mouseup',()=>{drag=null; pan=null;});
canvas.addEventListener('wheel',e=>{e.preventDefault(); const k=Math.exp(-e.deltaY*0.001); scale=Math.max(0.1, Math.min(5, scale*k));},{passive:false});
"##);
    html.push_str("</script></body></html>");
    Ok(html)
}
