//! Self-contained, offline-capable single-binary RustMQ Unified Web Management Console
//! (embedded directly into `rustmq` binary without external assets or CDN dependencies).

pub const DASHBOARD_HTML: &str = r#"<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>RustMQ Unified Console</title>
<style>
  :root {
    --bg: #0f172a; --card: #1e293b; --border: #334155;
    --text: #e2e8f0; --muted: #94a3b8; --accent: #38bdf8;
    --ok: #22c55e; --warn: #f59e0b; --err: #ef4444;
  }
  * { box-sizing: border-box; }
  body { margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); }
  header { display: flex; justify-content: space-between; align-items: center; padding: 16px 24px; border-bottom: 1px solid var(--border); background: #0b1220; }
  header h1 { margin: 0; font-size: 20px; color: var(--accent); letter-spacing: 0.4px; }
  .badge { display: inline-block; padding: 3px 10px; border-radius: 999px; font-size: 12px; font-weight: 600; background: #1e3a5f; color: var(--accent); }
  .badge.ok { background: #14532d; color: #86efac; }
  .badge.warn { background: #78350f; color: #fde68a; }
  main { max-width: 1320px; margin: 20px auto; padding: 0 20px 40px; display: grid; gap: 18px; }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 16px; }
  .card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 16px; }
  .card h2 { margin: 0 0 12px; font-size: 15px; color: var(--accent); display: flex; justify-content: space-between; align-items: center; }
  .kv { display: flex; justify-content: space-between; padding: 5px 0; border-bottom: 1px solid rgba(148,163,184,0.12); font-size: 13px; }
  .kv:last-child { border-bottom: none; }
  .kv span:first-child { color: var(--muted); }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid rgba(148,163,184,0.15); }
  th { color: var(--muted); font-weight: 600; }
  .controls { display: flex; gap: 8px; flex-wrap: wrap; margin-top: 10px; }
  input, button { background: #0f172a; color: var(--text); border: 1px solid var(--border); border-radius: 6px; padding: 6px 10px; font-size: 13px; }
  button { cursor: pointer; background: #0284c7; border-color: #0284c7; font-weight: 600; }
  button.danger { background: #b91c1c; border-color: #b91c1c; }
  .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
  #msg { font-size: 13px; color: var(--ok); min-height: 18px; }
</style>
</head>
<body>
<header>
  <h1>RustMQ Unified Broker Console</h1>
  <div>
    <span id="hdr-mode" class="badge">loading...</span>
    <span id="hdr-health" class="badge ok">online</span>
  </div>
</header>
<main>
  <div id="msg"></div>
  <div class="grid">
    <div class="card">
      <h2>Node & Resources</h2>
      <div id="node-box">Loading...</div>
    </div>
    <div class="card">
      <h2>Multi-Raft Cluster</h2>
      <div id="raft-box">Loading...</div>
    </div>
    <div class="card">
      <h2>RabbitMQ Engine (Multi-Protocol)</h2>
      <div id="rmq-box">Loading...</div>
    </div>
    <div class="card">
      <h2>RocketMQ Engine (4.x & 5.x)</h2>
      <div id="rocket-box">Loading...</div>
    </div>
  </div>

  <div class="card">
    <h2>Active Listeners (Single Binary)</h2>
    <div id="listeners-box" class="mono"></div>
  </div>

  <div class="card">
    <h2>Dynamic Cluster Membership (Add / Remove Node)</h2>
    <table id="peers-table"><thead><tr><th>Node ID</th><th>Raft Address</th><th>Reachable</th><th>Action</th></tr></thead><tbody></tbody></table>
    <div class="controls">
      <input id="new-peer-id" type="number" min="1" placeholder="Node ID (e.g. 4)" />
      <input id="new-peer-addr" type="text" placeholder="Raft Addr (e.g. 127.0.0.1:19004)" />
      <button onclick="addNode()">Add Cluster Node</button>
      <button onclick="refreshAll()">Refresh Now</button>
    </div>
  </div>

  <div class="grid">
    <div class="card">
      <h2>RabbitMQ Queues</h2>
      <table id="rmq-queues"><thead><tr><th>VHost</th><th>Name</th><th>Type</th><th>Ready</th><th>Unacked</th></tr></thead><tbody></tbody></table>
    </div>
    <div class="card">
      <h2>RocketMQ Topics</h2>
      <table id="rocket-topics"><thead><tr><th>Topic</th><th>ReadQ</th><th>WriteQ</th><th>Perm</th></tr></thead><tbody></tbody></table>
      <div class="controls">
        <input id="new-topic-name" type="text" placeholder="New Topic Name" />
        <input id="new-topic-queues" type="number" min="1" value="4" style="width:70px" />
        <button onclick="createTopic()">Create Topic</button>
      </div>
    </div>
  </div>
</main>
<script>
const escHtml = (s) => String(s ?? '')
  .replace(/&/g, '&amp;')
  .replace(/</g, '&lt;')
  .replace(/>/g, '&gt;')
  .replace(/"/g, '&quot;')
  .replace(/'/g, '&#39;');
const kv = (k, v) => `<div class="kv"><span>${escHtml(k)}</span><span class="mono">${escHtml(v)}</span></div>`;
const fmtBytes = (b) => b == null ? 'n/a' : b >= 1048576 ? (b/1048576).toFixed(1)+' MiB' : (b/1024).toFixed(1)+' KiB';
const setMsg = (t, err=false) => { const el=document.getElementById('msg'); el.style.color=err?'#ef4444':'#22c55e'; el.textContent=t; };

async function refreshAll() {
  try {
    const info = await (await fetch('/api/v1/node/info')).json();
    document.getElementById('hdr-mode').textContent = `Node #${info.node_id} · ${info.mode} · v${info.version}`;
    const bp = info.resources;
    const hBadge = document.getElementById('hdr-health');
    hBadge.textContent = bp.backpressure_active ? 'BACKPRESSURE' : 'HEALTHY';
    hBadge.className = 'badge ' + (bp.backpressure_active ? 'warn' : 'ok');

    document.getElementById('node-box').innerHTML =
      kv('Process RSS', `${fmtBytes(bp.process_rss_bytes)} / ${fmtBytes(bp.max_memory_bytes)}`) +
      kv('Disk Usage', bp.disk_usage_ratio != null ? `${(bp.disk_usage_ratio*100).toFixed(1)}% (limit ${(bp.disk_watermark*100).toFixed(0)}%)` : 'n/a') +
      kv('Backpressure', bp.backpressure_active ? bp.reason : 'none');

    const mg = info.cluster.metadata_group;
    document.getElementById('raft-box').innerHTML =
      kv('Metadata Role', mg.role) +
      kv('Term / Leader', `T${mg.term} / Node ${mg.leader_id ?? 'none'}`) +
      kv('Commit / Applied', `${mg.commit_index} / ${mg.applied_index}`) +
      kv('Data Shards', info.cluster.shard_groups.length);

    document.getElementById('rmq-box').innerHTML = info.rabbitmq ?
      kv('Exchanges / Queues', `${info.rabbitmq.exchange_count} / ${info.rabbitmq.queue_count}`) +
      kv('Conns / Channels', `${info.rabbitmq.connection_count} / ${info.rabbitmq.channel_count}`) +
      kv('Ready / Unacked', `${info.rabbitmq.messages_ready} / ${info.rabbitmq.messages_unacknowledged}`) +
      kv('Published / Acked', `${info.rabbitmq.total_published} / ${info.rabbitmq.total_acked}`) : kv('Status', 'disabled');

    document.getElementById('rocket-box').innerHTML = info.rocketmq ?
      kv('Cluster / Broker', `${info.rocketmq.cluster_name} / ${info.rocketmq.broker_name}`) +
      kv('Topics / Groups', `${info.rocketmq.topic_count} / ${info.rocketmq.group_count}`) +
      kv('Put / Get Total', `${info.rocketmq.msg_put_total} / ${info.rocketmq.msg_get_total}`) +
      kv('CommitLog Range', `[${info.rocketmq.commit_log_min_offset}, ${info.rocketmq.commit_log_max_offset})`) : kv('Status', 'disabled');

    document.getElementById('listeners-box').innerHTML = Object.entries(info.listeners)
      .filter(([,v]) => v != null)
      .map(([k,v]) => kv(k, v)).join('');

    const ptb = document.querySelector('#peers-table tbody');
    ptb.innerHTML = info.cluster.peers.map(p => {
      const pid = Number(p.id);
      return `<tr>
      <td class="mono">${escHtml(p.id)}</td><td class="mono">${escHtml(p.addr)}</td><td>${p.connected ? 'yes' : 'no'}</td>
      <td>${info.mode === 'cluster' ? `<button class="danger" onclick="removeNode(${Number.isFinite(pid) ? pid : 0})">Remove</button>` : '-'}</td>
    </tr>`;
    }).join('');

    if (info.rabbitmq_enabled) {
      const qs = await (await fetch('/api/v1/rabbitmq/queues')).json();
      document.querySelector('#rmq-queues tbody').innerHTML = qs.slice(0, 25).map(q =>
        `<tr><td>${escHtml(q.meta.vhost)}</td><td class="mono">${escHtml(q.meta.name)}</td><td>${escHtml(q.meta.queue_type)}</td><td>${escHtml(q.messages_ready)}</td><td>${escHtml(q.messages_unacknowledged)}</td></tr>`
      ).join('') || '<tr><td colspan="5">No queues</td></tr>';
    }
    if (info.rocketmq_enabled) {
      const ts = await (await fetch('/api/v1/rocketmq/topics')).json();
      document.querySelector('#rocket-topics tbody').innerHTML = ts.slice(0, 25).map(t =>
        `<tr><td class="mono">${escHtml(t.topicName)}</td><td>${escHtml(t.readQueueNums)}</td><td>${escHtml(t.writeQueueNums)}</td><td>${escHtml(t.perm)}</td></tr>`
      ).join('') || '<tr><td colspan="4">No topics</td></tr>';
    }
  } catch (e) { setMsg('Refresh failed: ' + e, true); }
}

async function addNode() {
  const id = Number(document.getElementById('new-peer-id').value);
  const addr = document.getElementById('new-peer-addr').value.trim();
  const r = await fetch('/api/v1/cluster/nodes', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({id, addr}) });
  setMsg(r.ok ? `Added node ${id}` : await r.text(), !r.ok);
  refreshAll();
}
async function removeNode(id) {
  const r = await fetch(`/api/v1/cluster/nodes/${id}`, { method: 'DELETE' });
  setMsg(r.ok ? `Removed node ${id}` : await r.text(), !r.ok);
  refreshAll();
}
async function createTopic() {
  const topic_name = document.getElementById('new-topic-name').value.trim();
  const queues = Number(document.getElementById('new-topic-queues').value) || 4;
  const r = await fetch('/api/v1/rocketmq/topics', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({topic_name, read_queue_nums: queues, write_queue_nums: queues}) });
  setMsg(r.ok ? `Topic ${topic_name} created` : await r.text(), !r.ok);
  refreshAll();
}
refreshAll();
setInterval(refreshAll, 5000);
</script>
</body>
</html>
"#;

#[cfg(test)]
mod tests {
    use super::DASHBOARD_HTML;

    #[test]
    fn dashboard_escapes_dynamic_html_and_reads_peer_connected() {
        assert!(
            DASHBOARD_HTML.contains("function escHtml") || DASHBOARD_HTML.contains("const escHtml"),
            "dashboard must define an HTML escaping helper"
        );
        assert!(
            DASHBOARD_HTML.contains("p.connected") && !DASHBOARD_HTML.contains("p.reachable"),
            "dashboard must read PeerStatus.connected instead of nonexistent p.reachable"
        );
        assert!(
            DASHBOARD_HTML.contains("escHtml(q.meta.name)")
                && DASHBOARD_HTML.contains("escHtml(t.topicName)")
                && DASHBOARD_HTML.contains("escHtml(p.addr)"),
            "dashboard must HTML-escape queue, topic, and peer fields"
        );
    }
}
