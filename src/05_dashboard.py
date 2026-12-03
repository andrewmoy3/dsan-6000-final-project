"""Build the self-contained interactive dashboard (dashboard.html) from gold CSVs."""
import json
import os
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
daily = pd.read_csv(os.path.join(ROOT, "outputs", "daily_by_group.csv"))
cols = ["date", "household_type", "census_persons", "census_households",
        "census_children", "intake_persons", "intake_households"]
data = daily[cols].to_dict(orient="list")
meta = {"first": daily.date.min(), "last": daily.date.max(),
        "last_intake": "2026-11-11", "warmup_end": "2026-02-21"}

html = r"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>NYC Shelter Census Dashboard</title>
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
<style>
 body{font-family:system-ui,-apple-system,Segoe UI,sans-serif;margin:0;background:#f6f7f9;color:#1d2330}
 header{background:#041e42;color:#fff;padding:14px 22px}
 header h1{font-size:19px;margin:0}
 header p{margin:4px 0 0;font-size:13px;opacity:.85}
 .wrap{max-width:1100px;margin:0 auto;padding:16px}
 .controls{display:flex;flex-wrap:wrap;gap:14px;align-items:end;background:#fff;padding:12px 14px;border-radius:8px;box-shadow:0 1px 2px rgba(0,0,0,.06)}
 label{font-size:12px;font-weight:600;display:flex;flex-direction:column;gap:4px}
 select,input{font:inherit;font-size:13px;padding:5px 6px;border:1px solid #c9ced6;border-radius:5px}
 .groups{display:flex;gap:10px;font-weight:400}
 .groups label{flex-direction:row;font-weight:400;align-items:center}
 .card{background:#fff;border-radius:8px;margin-top:14px;padding:10px 14px;box-shadow:0 1px 2px rgba(0,0,0,.06)}
 table{border-collapse:collapse;width:100%;font-size:13px}
 th,td{text-align:right;padding:6px 8px;border-bottom:1px solid #eceef2}
 th:first-child,td:first-child{text-align:left}
 .note{font-size:12px;color:#5b6474;margin:8px 0 0}
 .sw{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:6px}
</style></head><body>
<header><h1>NYC Homeless Shelter Census Dashboard</h1>
<p>Daily people in shelter (modeled) and daily intakes, by household type. Synthetic DSAN 6000 intake log, Feb&ndash;Nov 2026.</p></header>
<div class="wrap">
 <div class="controls">
  <label>Start date<input type="date" id="start"></label>
  <label>End date<input type="date" id="end"></label>
  <label>Metric<select id="metric">
    <option value="census_persons">People in shelter (modeled)</option>
    <option value="census_households">Households in shelter (modeled)</option>
    <option value="census_children">Children in shelter (modeled)</option>
    <option value="intake_persons">People entering (intakes)</option>
    <option value="intake_households">Households entering (intakes)</option>
  </select></label>
  <label>View<select id="view"><option value="daily">Daily</option><option value="monthly">Monthly average</option></select></label>
  <label>Groups<div class="groups" id="groups"></div></label>
 </div>
 <div class="card"><div id="chart" style="height:420px"></div></div>
 <div class="card"><table id="summary"><thead><tr>
   <th>Group</th><th>Average daily</th><th>Highest daily</th><th>Date of peak</th><th>Lowest daily</th><th>Days</th>
 </tr></thead><tbody></tbody></table>
 <p class="note">Shaded regions: the first week (stays begun before logging started are missing) and the days after the last logged intake (no new arrivals recorded), where modeled counts are biased low. The log contains no exit records, so each household is counted from its intake date until its scheduled follow-up date. Days with no records appear as zeros rather than being dropped.</p></div>
</div>
<script>
const D = __DATA__, M = __META__;
const GROUPS = ["Single adult","Family with children","Young adult"];
const COLORS = {"Single adult":"#2a6fbb","Family with children":"#d9822b","Young adult":"#3a9e6f","All groups":"#1d2330"};
const $ = id => document.getElementById(id);
const rows = D.date.map((d,i)=>Object.fromEntries(Object.keys(D).map(k=>[k,D[k][i]])));
$("groups").innerHTML = ["All groups",...GROUPS].map((g,i)=>
  `<label><input type="checkbox" value="${g}" ${i?"checked":""}><span class="sw" style="background:${COLORS[g]}"></span>${g}</label>`).join("");
$("start").value=M.first; $("end").value=M.last;
$("start").min=$("end").min=M.first; $("start").max=$("end").max=M.last;

function series(g, metric, s, e){
  const by = {};
  rows.forEach(r=>{ if(r.date<s||r.date>e) return; if(g!=="All groups"&&r.household_type!==g) return;
    by[r.date]=(by[r.date]||0)+r[metric]; });
  const dates=Object.keys(by).sort(); return {dates, vals:dates.map(d=>by[d])};
}
function monthly(sr){
  const m={}; sr.dates.forEach((d,i)=>{const k=d.slice(0,7); (m[k]=m[k]||[]).push(sr.vals[i]);});
  const ks=Object.keys(m).sort(); return {dates:ks.map(k=>k+"-15"), vals:ks.map(k=>m[k].reduce((a,b)=>a+b,0)/m[k].length)};
}
function render(){
  let s=$("start").value, e=$("end").value; if(s>e)[s,e]=[e,s];
  const metric=$("metric").value, view=$("view").value;
  const sel=[...document.querySelectorAll("#groups input:checked")].map(x=>x.value);
  const traces=[], body=[];
  sel.forEach(g=>{
    const sr=series(g,metric,s,e), shown=view==="monthly"?monthly(sr):sr;
    traces.push({x:shown.dates,y:shown.vals,name:g,mode:view==="monthly"?"lines+markers":"lines",
      line:{color:COLORS[g],width:view==="monthly"?2.5:1.5},hovertemplate:"%{x|%b %d, %Y}<br>%{y:,.0f}<extra>"+g+"</extra>"});
    if(!sr.vals.length) return;
    const avg=sr.vals.reduce((a,b)=>a+b,0)/sr.vals.length;
    let pi=0,li=0; sr.vals.forEach((v,i)=>{if(v>sr.vals[pi])pi=i; if(v<sr.vals[li])li=i;});
    body.push(`<tr><td><span class="sw" style="background:${COLORS[g]}"></span>${g}</td><td>${avg.toLocaleString(undefined,{maximumFractionDigits:1})}</td>
      <td>${sr.vals[pi].toLocaleString()}</td><td>${sr.dates[pi]}</td><td>${sr.vals[li].toLocaleString()}</td><td>${sr.vals.length}</td></tr>`);
  });
  $("summary").querySelector("tbody").innerHTML = body.join("") || '<tr><td colspan="6">Select at least one group.</td></tr>';
  const shade=(a,b)=>({type:"rect",xref:"x",yref:"paper",x0:a,x1:b,y0:0,y1:1,fillcolor:"#000",opacity:.07,line:{width:0},layer:"below"});
  Plotly.react("chart",traces,{margin:{t:30,r:10,b:40,l:60},hovermode:"x unified",
    legend:{orientation:"h",y:1.08},yaxis:{title:$("metric").selectedOptions[0].text,rangemode:"tozero"},
    xaxis:{range:[s,e],rangeslider:{visible:true}},
    shapes:[shade(M.first,M.warmup_end),shade(M.last_intake,M.last)]},{displaylogo:false,responsive:true});
}
["start","end","metric","view"].forEach(id=>$(id).addEventListener("change",render));
$("groups").addEventListener("change",render);
render();
document.getElementById("chart").on("plotly_relayout",ev=>{
  const a=ev["xaxis.range[0]"]||(ev["xaxis.range"]||[])[0], b=ev["xaxis.range[1]"]||(ev["xaxis.range"]||[])[1];
  if(a&&b){$("start").value=String(a).slice(0,10);$("end").value=String(b).slice(0,10);render();}
});
</script></body></html>"""
html = html.replace("__DATA__", json.dumps(data)).replace("__META__", json.dumps(meta))
with open(os.path.join(ROOT, "dashboard.html"), "w") as f:
    f.write(html)
print("dashboard.html", round(len(html) / 1024), "KB")
