"""Serve a localhost-only dashboard for current coordinator telemetry.
The browser polls live JSON and renders queue, utilization, throughput, and latency.
"""
import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path

PAGE = '''<!doctype html><html><head><meta charset="utf-8"><title>DRM Dashboard</title>
<style>body{font:16px system-ui;margin:40px;background:#f5f7fa;color:#162d40}table{border-collapse:collapse;background:white}td,th{padding:12px;border-bottom:1px solid #ddd}progress{width:180px}#status{padding:12px;background:white}svg{background:white;max-width:100%}</style></head><body>
<h1>Distributed Resource Marketplace</h1><p id="status">Waiting for telemetry...</p>
<p>Resource utilization shows reserved estimates, not OS CPU/RAM measurements. Per-worker queues are zero: waiting work stays in the coordinator.</p>
<table><thead><tr><th>Worker</th><th>Health</th><th>In flight</th><th>Queue</th><th>CPU reservation</th><th>Memory reservation</th></tr></thead><tbody id="workers"></tbody></table>
<h2>Recent throughput (blue) and mean latency (orange)</h2><p id="scale"></p><svg id="chart" width="900" height="200"></svg>
<script>
// Poll the local telemetry endpoint and rebuild display elements using text nodes.
async function refresh(){try{const response=await fetch('/api/metrics');if(!response.ok)throw Error('No telemetry yet');const d=await response.json();if(window.runId!==d.run_id){window.historyPoints=[];window.runId=d.run_id;}const points=window.historyPoints||[];points.push(d);if(points.length>100)points.shift();window.historyPoints=points;
document.getElementById('status').textContent=`Run ${d.run_id} | elapsed ${d.elapsed_sec.toFixed(1)}s | queued ${d.queue_length} | completed ${d.completed} | unsuccessful ${d.failed} | throughput ${d.throughput.toFixed(2)}/s | mean latency ${d.avg_latency_ms.toFixed(1)}ms`;
const body=document.getElementById('workers');body.replaceChildren();for(const w of d.workers){const row=document.createElement('tr');for(const value of [w.worker_id,w.healthy?'healthy':'unreachable',w.active_tasks,w.queue_length]){const td=document.createElement('td');td.textContent=value;row.append(td);}for(const value of [w.cpu_utilization,w.memory_utilization]){const td=document.createElement('td'),bar=document.createElement('progress');bar.max=1;bar.value=value;td.append(bar,document.createTextNode(` ${(value*100).toFixed(1)}%`));row.append(td);}body.append(row);}
const chart=document.getElementById('chart');chart.replaceChildren();const maxT=Math.max(1,...points.map(p=>p.throughput)),maxL=Math.max(1,...points.map(p=>p.avg_latency_ms));document.getElementById('scale').textContent=`Blue scale: 0-${maxT.toFixed(1)} tasks/s; orange scale: 0-${maxL.toFixed(1)} ms (independent axes).`;for(const [key,max,color] of [['throughput',maxT,'#337ca0'],['avg_latency_ms',maxL,'#e07828']]){const line=document.createElementNS('http://www.w3.org/2000/svg','polyline');line.setAttribute('points',points.map((p,i)=>`${i*9},${190-p[key]/max*180}`).join(' '));line.setAttribute('fill','none');line.setAttribute('stroke',color);line.setAttribute('stroke-width','2');chart.append(line);}}catch(e){document.getElementById('status').textContent=e.message;}}
refresh();setInterval(refresh,1000);
</script></body></html>'''


class Handler(BaseHTTPRequestHandler):
    # Serve only the dashboard or its telemetry object; never expose arbitrary files.
    def do_GET(self):
        if self.path == '/':
            payload, kind = PAGE.encode(), 'text/html; charset=utf-8'
        elif self.path == '/api/metrics':
            try:
                payload = self.server.telemetry_path.read_bytes()
                json.loads(payload)
            except (OSError, ValueError):
                self.send_error(503, 'No telemetry yet')
                return
            kind = 'application/json'
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header('Content-Type', kind)
        self.send_header('Content-Length', str(len(payload)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        self.wfile.write(payload)


# Bind the read-only dashboard to loopback with an explicit telemetry file.
def main():
    parser = argparse.ArgumentParser(description='Local DRM dashboard')
    parser.add_argument('--results-dir', default='results')
    parser.add_argument('--port', type=int, default=8080)
    args = parser.parse_args()
    with ThreadingHTTPServer(('127.0.0.1', args.port), Handler) as server:
        server.telemetry_path = Path(args.results_dir) / 'live.json'
        print(f'Dashboard: http://127.0.0.1:{args.port}', flush=True)
        server.serve_forever()


if __name__ == '__main__':
    main()
