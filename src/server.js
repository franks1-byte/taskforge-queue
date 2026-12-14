'use strict';
const http = require('http');
const path = require('path');
const { TaskQueue } = require('./queue');

const PORT = Number(process.env.PORT) || 3100;

const DASHBOARD_HTML = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>TaskForge Queue Monitor</title>
  <style>
    :root { --bg:#0d1117; --card:#161b22; --border:#30363d; --text:#e6edf3; --muted:#8b949e; --accent:#f59e0b; }
    * { box-sizing:border-box; }
    body { margin:0; font-family:system-ui,Segoe UI,Roboto,sans-serif; background:var(--bg); color:var(--text); }
    header { display:flex; align-items:center; gap:14px; padding:14px 24px; background:var(--card); border-bottom:1px solid var(--border); }
    header h1 { margin:0; font-size:18px; color:var(--accent); }
    main { max-width:1040px; margin:20px auto; padding:0 16px; display:grid; gap:16px; }
    .stats { display:grid; grid-template-columns:repeat(auto-fit,minmax(140px,1fr)); gap:10px; }
    .stat { background:var(--card); border:1px solid var(--border); border-radius:10px; padding:12px; }
    .stat b { font-size:24px; display:block; color:var(--accent); }
    .card { background:var(--card); border:1px solid var(--border); border-radius:10px; padding:16px; }
    .row { display:flex; gap:8px; flex-wrap:wrap; }
    input, select, button { font:inherit; border-radius:8px; border:1px solid var(--border); background:var(--bg); color:var(--text); padding:8px 12px; }
    button { background:var(--accent); color:#0d1117; font-weight:700; border:0; cursor:pointer; }
    table { width:100%; border-collapse:collapse; font-size:13px; }
    th, td { text-align:left; padding:8px; border-bottom:1px solid var(--border); }
    .badge { padding:2px 8px; border-radius:999px; font-size:11px; font-weight:700; text-transform:uppercase; }
    .queued { background:#1d4ed844; color:#60a5fa; } .running { background:#b4530944; color:#fbbf24; }
    .completed { background:#15803d44; color:#4ade80; } .dlq { background:#b91c1c44; color:#f87171; }
  </style>
</head>
<body>
  <header><h1>⚙ TaskForge Queue</h1><span style="color:var(--muted)">Persistent Priority Job Queue &amp; DLQ</span></header>
  <main>
    <div id="stats" class="stats"></div>
    <div class="card">
      <div class="row">
        <select id="type"><option value="email">email</option><option value="resize">resize</option><option value="flaky">flaky (tests DLQ)</option></select>
        <input id="payload" value='{"to":"user@example.com"}' style="flex:1" />
        <input id="priority" type="number" value="5" min="1" max="10" style="width:90px" title="Priority (1=highest)" />
        <button id="enqueue">Enqueue Job</button>
      </div>
    </div>
    <div class="card">
      <table><thead><tr><th>Type</th><th>Status</th><th>Priority</th><th>Attempts</th><th>Info</th><th>Action</th></tr></thead><tbody id="jobs"></tbody></table>
    </div>
  </main>
  <script>
    const $ = (id) => document.getElementById(id);
    async function refresh() {
      const [s, j] = await Promise.all([fetch('/api/stats').then(r=>r.json()), fetch('/api/jobs').then(r=>r.json())]);
      $('stats').innerHTML = Object.entries(s).map(([k,v]) => '<div class="stat"><span>'+k+'</span><b>'+v+'</b></div>').join('');
      $('jobs').innerHTML = j.jobs.slice(0, 30).map(job => {
        const info = job.lastError || JSON.stringify(job.result || job.payload);
        const btn = job.status === 'dlq' ? '<button onclick="retry(\\''+job.id+'\\')">Retry</button>' : '';
        return '<tr><td>'+job.type+'</td><td><span class="badge '+job.status+'">'+job.status+'</span></td><td>'+job.priority+'</td><td>'+job.attempts+'/'+job.maxAttempts+'</td><td>'+info.slice(0,60)+'</td><td>'+btn+'</td></tr>';
      }).join('');
    }
    window.retry = async (id) => { await fetch('/api/jobs/' + id + '/retry', { method: 'POST' }); refresh(); };
    $('enqueue').onclick = async () => {
      await fetch('/api/jobs', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ type: $('type').value, payload: JSON.parse($('payload').value || '{}'), priority: Number($('priority').value) }),
      });
      refresh();
    };
    refresh(); setInterval(refresh, 1000);
  </script>
</body>
</html>`;

function createApp(queue) {
  return http.createServer((req, res) => {
    const url = new URL(req.url, 'http://localhost');
    if (req.method === 'GET' && url.pathname === '/') {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      return res.end(DASHBOARD_HTML);
    }
    if (req.method === 'GET' && url.pathname === '/api/stats') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      return res.end(JSON.stringify(queue.stats()));
    }
    if (req.method === 'GET' && url.pathname === '/api/jobs') {
      const status = url.searchParams.get('status') || '';
      res.writeHead(200, { 'Content-Type': 'application/json' });
      return res.end(JSON.stringify({ jobs: queue.list(status) }));
    }
    if (req.method === 'POST' && url.pathname === '/api/jobs') {
      let raw = '';
      req.on('data', (c) => (raw += c));
      req.on('end', () => {
        try {
          const body = JSON.parse(raw || '{}');
          const job = queue.enqueue(body.type || 'email', body.payload || {}, {
            priority: body.priority ?? 5,
            delayMs: body.delayMs ?? 0,
            maxAttempts: body.maxAttempts ?? 3,
          });
          res.writeHead(201, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ job }));
        } catch (err) {
          res.writeHead(400, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: err.message }));
        }
      });
      return;
    }
    const retryMatch = url.pathname.match(/^\/api\/jobs\/([^/]+)\/retry$/);
    if (req.method === 'POST' && retryMatch) {
      const job = queue.retryFromDlq(retryMatch[1]);
      res.writeHead(job ? 200 : 404, { 'Content-Type': 'application/json' });
      return res.end(JSON.stringify(job ? { job } : { error: 'Not in DLQ' }));
    }
    res.writeHead(404, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'Not found' }));
  });
}

if (require.main === module) {
  const queue = new TaskQueue({ filePath: path.join(__dirname, '..', 'data', 'jobs.json'), concurrency: 4 });
  queue.register('email', async (p) => { await new Promise((r) => setTimeout(r, 150)); return { sentTo: p.to || 'unknown' }; });
  queue.register('resize', async (p) => { await new Promise((r) => setTimeout(r, 250)); return { resized: true, ...p }; });
  queue.register('flaky', async () => { throw new Error('Simulated upstream timeout'); });
  queue.start();
  createApp(queue).listen(PORT, () => console.log(`TaskForge Monitor running at http://localhost:${PORT}`));
}

module.exports = { createApp, TaskQueue };
