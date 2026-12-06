// baseDB desktop app: the window's logic. Every call into the database goes
// through the Go methods Wails binds (../wailsjs/go/main/App).
import './style.css';
import {
    AddDemoNode, Browse, ChooseFolder, Connect, Console, CreateDatabase, Delete, Disconnect,
    Info, Load, NodeCommand, Nodes, OpenDatabase, Pin, Put, StartDemoCluster, StartLoad,
    StartNode, Stats, StopLoad, StopNode,
} from '../wailsjs/go/main/App';

const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
}[c]));
const errText = (e) => String(e?.message ?? e ?? 'error').replace(/^Error:\s*/, '');
const fmt = (n) => Number(n || 0).toLocaleString('en-US');

let info = {mode: '', where: '', nodes: [], pin: '', demo: false, cluster: false};
let view = 'connect';

// ---- toast ----------------------------------------------------------------

let toastTimer;
function toast(msg, isErr = false) {
    const t = $('toast');
    t.textContent = msg;
    t.className = 'toast' + (isErr ? ' err' : '');
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => t.classList.add('hidden'), isErr ? 5000 : 2500);
}

// Runs an action from a button: disables it meanwhile, shows the error.
async function act(btn, f) {
    if (btn) btn.disabled = true;
    try {
        return await f();
    } catch (e) {
        toast(errText(e), true);
    } finally {
        if (btn) btn.disabled = false;
    }
}

// ---- views ----------------------------------------------------------------

function show(name) {
    view = name;
    document.querySelectorAll('nav button').forEach((b) => b.classList.toggle('active', b.dataset.view === name));
    document.querySelectorAll('.view').forEach((v) => v.classList.toggle('active', v.id === 'view-' + name));
    if (name === 'data') refreshData();
    if (name === 'console') $('console-line').focus();
    if (name === 'dashboard') { resizeCharts(); pollStats(); }
    if (name === 'cluster') pollNodes();
}
document.querySelectorAll('nav button').forEach((b) => b.addEventListener('click', () => show(b.dataset.view)));

function setInfo(i) {
    const before = info.where;
    info = i || {mode: ''};
    const on = info.mode !== '';
    $('status').classList.toggle('on', on);
    document.querySelector('.status-text').textContent = !on ? 'Not connected'
        : info.demo ? 'Demo cluster' : info.mode === 'local' ? info.where : 'Server ' + info.where;
    $('current').classList.toggle('hidden', !on);
    $('current-where').textContent = info.demo ? `demo cluster (${info.nodes.length} nodes)` : info.where;
    const target = !on ? '' : info.mode === 'local' ? `folder <b>${esc(info.where)}</b>`
        : info.pin ? `node <b>${esc(info.pin)}</b>` : info.cluster ? 'the <b>leader</b>' : `<b>${esc(info.where)}</b>`;
    $('data-target').innerHTML = target;
    $('dash-target').innerHTML = target;
    $('btn-addnode').classList.toggle('hidden', !info.demo);
    renderPin();
    if (before !== info.where) {
        resetSeries();
        resetConsole();
        dataState.loaded = false;
    }
}

function needConnection() {
    if (info.mode === '') {
        toast('Create, open or connect to a database first', true);
        show('connect');
        return true;
    }
    return false;
}

// ---- connect --------------------------------------------------------------

document.querySelectorAll('[data-pick]').forEach((b) => b.addEventListener('click', () => act(b, async () => {
    const dir = await ChooseFolder(b.dataset.pick === 'new-dir' ? 'Folder for the new database' : 'Database folder');
    if (dir) $(b.dataset.pick).value = dir;
})));

async function connected(p, msg) {
    setInfo(await p);
    toast(msg);
    show('data');
}

$('btn-create').addEventListener('click', (e) => act(e.target, () =>
    connected(CreateDatabase($('new-dir').value.trim()), 'Database created')));
$('btn-open').addEventListener('click', (e) => act(e.target, () =>
    connected(OpenDatabase($('open-dir').value.trim()), 'Database opened')));
$('btn-connect').addEventListener('click', (e) => act(e.target, () =>
    connected(Connect($('addr').value), 'Connected')));
$('addr').addEventListener('keydown', (e) => { if (e.key === 'Enter') $('btn-connect').click(); });
$('btn-demo').addEventListener('click', (e) => act(e.target, async () => {
    e.target.textContent = 'Starting…';
    try {
        setInfo(await StartDemoCluster());
    } finally {
        e.target.textContent = 'Start demo cluster';
    }
    toast('Demo cluster started: 3 nodes');
    show('cluster');
}));
$('btn-disconnect').addEventListener('click', (e) => act(e.target, async () => {
    await Disconnect();
    setInfo(await Info());
    loadRunning = false;
    renderLoad({running: false});
}));

// ---- data browser ---------------------------------------------------------

const PAGE = 100;
const dataState = {entries: [], next: '', more: false, total: 0, loaded: false};

async function refreshData(append = false) {
    if (info.mode === '') {
        dataState.entries = [];
        renderRows();
        $('rows-empty').textContent = 'Not connected.';
        return;
    }
    try {
        const p = await Browse($('prefix').value, append ? dataState.next : '', PAGE);
        const entries = p.entries || [];
        dataState.entries = append ? dataState.entries.concat(entries) : entries;
        Object.assign(dataState, {next: p.next, more: p.more, total: p.total, loaded: true});
        $('rows-empty').textContent = 'No keys.';
        renderRows();
    } catch (e) {
        toast(errText(e), true);
    }
}

function renderRows() {
    const rows = dataState.entries.map((en, i) => `<tr>
        <td class="${en.keyBinary ? 'bin' : ''}" title="${esc(en.key)}">${esc(en.key)}</td>
        <td class="${en.valueBinary ? 'bin' : ''}" title="${esc(en.value.slice(0, 2000))}">${esc(en.value.slice(0, 300))}</td>
        <td class="num">${fmt(en.size)} B</td>
        <td class="actions"><button class="ghost small" data-edit="${i}">Edit</button><button class="ghost small danger" data-del="${i}">Delete</button></td>
    </tr>`);
    $('rows').innerHTML = rows.join('');
    $('rows-empty').classList.toggle('hidden', dataState.entries.length > 0);
    $('rows-count').textContent = dataState.total
        ? `Showing ${fmt(dataState.entries.length)} of ${fmt(dataState.total)} keys` : '';
    $('btn-more').classList.toggle('hidden', !dataState.more);
}

$('rows').addEventListener('click', (e) => {
    const b = e.target.closest('button');
    if (!b) return;
    if (b.dataset.edit) openEditor(dataState.entries[+b.dataset.edit]);
    if (b.dataset.del) {
        const en = dataState.entries[+b.dataset.del];
        if (!confirm(`Delete ${en.key}?`)) return;
        act(b, async () => {
            await Delete(en.keyB64);
            toast('Deleted');
            refreshData();
        });
    }
});
$('btn-search').addEventListener('click', () => refreshData());
$('prefix').addEventListener('keydown', (e) => { if (e.key === 'Enter') refreshData(); });
$('btn-more').addEventListener('click', (e) => act(e.target, () => refreshData(true)));
$('btn-add').addEventListener('click', () => { if (!needConnection()) openEditor(null); });

// The editor: adding a key, or changing the value of one (the key is fixed
// then; to rename, add the new key and delete the old one).
function openEditor(en) {
    $('editor-title').textContent = en ? 'Edit value' : 'Add key';
    $('ed-key').value = en ? en.key : '';
    $('ed-key').readOnly = !!en;
    $('ed-value').value = en ? en.value : '';
    $('ed-error').classList.add('hidden');
    $('editor').classList.remove('hidden');
    (en ? $('ed-value') : $('ed-key')).focus();
}
const closeEditor = () => $('editor').classList.add('hidden');
$('ed-cancel').addEventListener('click', closeEditor);
$('editor').addEventListener('keydown', (e) => {
    if (e.key === 'Escape') closeEditor();
    if (e.key === 'Enter' && e.ctrlKey) $('ed-save').click();
});
$('ed-save').addEventListener('click', async (e) => {
    const key = $('ed-key').value;
    if (key === '') {
        $('ed-error').textContent = 'The key cannot be empty';
        $('ed-error').classList.remove('hidden');
        return;
    }
    e.target.disabled = true;
    try {
        await Put(key, $('ed-value').value);
        closeEditor();
        toast('Saved');
        refreshData();
    } catch (err) {
        $('ed-error').textContent = errText(err);
        $('ed-error').classList.remove('hidden');
    } finally {
        e.target.disabled = false;
    }
});

// ---- console --------------------------------------------------------------

const history = [];
let histPos = 0;

function printLines(lines) {
    const out = $('console-out');
    const html = lines.map((l) => `<div class="${esc(l.kind)}">${esc(l.text) || '&nbsp;'}</div>`).join('');
    out.insertAdjacentHTML('beforeend', html);
    // Keep the console from growing without bound.
    while (out.childElementCount > 5000) out.firstElementChild.remove();
    out.scrollTop = out.scrollHeight;
}

function resetConsole() {
    $('console-out').innerHTML = '';
    $('prompt').textContent = 'basedb>';
    if (info.mode !== '') {
        printLines([{text: `Connected to ${info.demo ? 'the demo cluster' : info.where}. Type help for the commands.`, kind: 'dim'}]);
    }
}

$('console-line').addEventListener('keydown', async (e) => {
    const input = e.target;
    if (e.key === 'ArrowUp' || e.key === 'ArrowDown') {
        e.preventDefault();
        if (!history.length) return;
        histPos = Math.max(0, Math.min(history.length, histPos + (e.key === 'ArrowUp' ? -1 : 1)));
        input.value = history[histPos] ?? '';
        return;
    }
    if (e.key !== 'Enter') return;
    const line = input.value;
    input.value = '';
    if (line.trim() === '') return;
    if (history[history.length - 1] !== line) history.push(line);
    histPos = history.length;
    printLines([{text: `${$('prompt').textContent} ${line}`, kind: 'in'}]);
    if (line.trim() === 'clear') {
        $('console-out').innerHTML = '';
        return;
    }
    if (needConnection()) return;
    input.disabled = true;
    try {
        const r = await Console(line);
        printLines(r.lines || []);
        $('prompt').textContent = r.prompt || 'basedb>';
        if (view === 'data') refreshData();
    } catch (err) {
        printLines([{text: 'error: ' + errText(err), kind: 'err'}]);
    } finally {
        input.disabled = false;
        input.focus();
    }
});
$('console-out').addEventListener('click', () => {
    if (!window.getSelection().toString()) $('console-line').focus();
});

// ---- charts ---------------------------------------------------------------

const POINTS = 60; // one per second: the last minute
const series = {commits: [], batch: [], hits: [], log: []};
let prevStats = null;

function resetSeries() {
    for (const k in series) series[k] = [];
    prevStats = null;
    drawCharts();
}

function push(name, v) {
    const s = series[name];
    s.push(v);
    if (s.length > POINTS) s.shift();
}

function resizeCharts() {
    for (const id of ['ch-commits', 'ch-batch', 'ch-hits', 'ch-log']) {
        const c = $(id);
        const r = c.getBoundingClientRect();
        if (r.width === 0) continue;
        const dpr = window.devicePixelRatio || 1;
        c.width = Math.round(r.width * dpr);
        c.height = Math.round(r.height * dpr);
    }
    drawCharts();
}
window.addEventListener('resize', resizeCharts);

function drawChart(id, data, color, fixedMax) {
    const c = $(id);
    const g = c.getContext('2d');
    const dpr = window.devicePixelRatio || 1;
    const w = c.width / dpr, h = c.height / dpr;
    g.setTransform(dpr, 0, 0, dpr, 0, 0);
    g.clearRect(0, 0, w, h);
    const left = 44, bottom = h - 16, top = 6, right = w - 4;
    let max = fixedMax ?? Math.max(1, ...data);
    if (!fixedMax) {
        // A round top value for the axis.
        const p = Math.pow(10, Math.floor(Math.log10(max)));
        max = Math.ceil(max / p) * p;
    }
    g.font = '11px Segoe UI, sans-serif';
    g.fillStyle = '#8a93a3';
    g.strokeStyle = '#2a2f3a';
    g.lineWidth = 1;
    g.textAlign = 'right';
    g.textBaseline = 'middle';
    for (let i = 0; i <= 2; i++) {
        const y = bottom - (bottom - top) * i / 2;
        g.beginPath(); g.moveTo(left, y + .5); g.lineTo(right, y + .5); g.stroke();
        const v = max * i / 2;
        g.fillText(v >= 1000 ? (v / 1000).toFixed(v % 1000 ? 1 : 0) + 'k' : +v.toFixed(1), left - 6, y);
    }
    g.textAlign = 'left';
    g.textBaseline = 'alphabetic';
    g.fillText('60 s', left, h - 2);
    g.textAlign = 'right';
    g.fillText('now', right, h - 2);
    if (data.length < 2) return;
    const x = (i) => left + (right - left) * (i + POINTS - data.length) / (POINTS - 1);
    const y = (v) => bottom - (bottom - top) * Math.min(v, max) / max;
    g.beginPath();
    data.forEach((v, i) => (i ? g.lineTo(x(i), y(v)) : g.moveTo(x(i), y(v))));
    g.strokeStyle = color;
    g.lineWidth = 2;
    g.lineJoin = 'round';
    g.stroke();
    g.lineTo(x(data.length - 1), bottom);
    g.lineTo(x(0), bottom);
    g.closePath();
    g.globalAlpha = .12;
    g.fillStyle = color;
    g.fill();
    g.globalAlpha = 1;
}

function drawCharts() {
    if (view !== 'dashboard') return;
    drawChart('ch-commits', series.commits, '#f5a524');
    drawChart('ch-batch', series.batch, '#5aa9ff');
    drawChart('ch-hits', series.hits, '#3ccf8e', 100);
    drawChart('ch-log', series.log, '#c792ea');
}

// ---- dashboard ------------------------------------------------------------

let statsBusy = false;
async function pollStats() {
    if (statsBusy || info.mode === '') return;
    statsBusy = true;
    try {
        const s = await Stats();
        const now = performance.now();
        if (prevStats) {
            const dt = (now - prevStats.t) / 1000;
            const dc = s.commits - prevStats.s.commits;
            const df = s.fsyncs - prevStats.s.fsyncs;
            const dh = s.poolHits - prevStats.s.poolHits;
            const dm = s.poolMisses - prevStats.s.poolMisses;
            if (dc >= 0 && dt > 0) { // a negative delta: another node or a restart
                push('commits', dc / dt);
                push('batch', df > 0 ? dc / df : 0);
                push('hits', dh + dm > 0 ? 100 * dh / (dh + dm) : (series.hits.at(-1) ?? 100));
            }
        }
        push('log', s.logBytes / 1024);
        prevStats = {s, t: now};
        renderTiles(s);
        drawCharts();
    } catch (e) {
        prevStats = null;
        $('tiles').innerHTML = `<div class="tile"><div class="v">—</div><div class="l">${esc(errText(e))}</div></div>`;
    } finally {
        statsBusy = false;
    }
}

function renderTiles(s) {
    const total = s.poolHits + s.poolMisses;
    const tiles = [
        ['Keys', fmt(s.keys)],
        ['Commits / s', fmt(Math.round(series.commits.at(-1) ?? 0))],
        ['Commits per fsync', (series.batch.at(-1) ?? 0).toFixed(1)],
        ['Pool hit ratio', total ? (100 * s.poolHits / total).toFixed(1) + ' %' : '—'],
        ['Tree height', fmt(s.height)],
        ['Pages', `${fmt(s.pagesAllocated)} <span class="muted" style="font-size:12px">${fmt(s.pagesFree)} free</span>`],
        ['Log', (s.logBytes / 1048576).toFixed(2) + ' MiB'],
        ['Locks held / deadlocks', `${fmt(s.locksHeld)} / ${fmt(s.deadlocks)}`],
    ];
    $('tiles').innerHTML = tiles.map(([l, v]) => `<div class="tile"><div class="v">${v}</div><div class="l">${esc(l)}</div></div>`).join('');
    $('stats-rows').innerHTML = (s.rows || []).map(([k, v]) => `<tr><td>${esc(k)}</td><td>${esc(v)}</td></tr>`).join('');
}

// Load generator.
let loadRunning = false;
$('load-clients').addEventListener('input', (e) => { $('load-n').textContent = e.target.value; });
$('btn-load').addEventListener('click', (e) => act(e.target, async () => {
    if (loadRunning) {
        await StopLoad();
    } else {
        if (needConnection()) return;
        await StartLoad(+$('load-clients').value);
    }
    renderLoad(await Load());
}));

function renderLoad(l) {
    loadRunning = l.running;
    $('btn-load').textContent = l.running ? 'Stop' : 'Start';
    $('btn-load').className = l.running ? 'ghost danger' : 'primary';
    $('load-clients').disabled = l.running;
    let t = l.running ? `${l.clients} clients · ${fmt(l.ops)} writes` : '';
    if (l.running && l.errors) t += ` · ${fmt(l.errors)} errors (${l.lastError})`;
    $('load-info').textContent = t;
}

async function pollLoad() {
    if (info.mode === '') return;
    try { renderLoad(await Load()); } catch { /* the next poll */ }
}

// ---- cluster --------------------------------------------------------------

function renderPin() {
    const sel = $('pin');
    const opts = [['', 'the leader']].concat((info.nodes || []).map((a) => [a, a]));
    sel.innerHTML = opts.map(([v, l]) => `<option value="${esc(v)}">${esc(l)}</option>`).join('');
    sel.value = info.pin || '';
    sel.disabled = !info.cluster;
}
$('pin').addEventListener('change', (e) => act(null, async () => {
    await Pin(e.target.value);
    setInfo(await Info());
    resetSeries();
    toast(e.target.value ? `Panels use ${e.target.value}` : 'Panels follow the leader');
}));

let nodesBusy = false;
async function pollNodes() {
    if (nodesBusy) return;
    nodesBusy = true;
    try {
        const nodes = info.mode === 'remote' ? (await Nodes()) || [] : [];
        renderNodes(nodes);
    } finally {
        nodesBusy = false;
    }
}

function renderNodes(nodes) {
    $('cluster-empty').classList.toggle('hidden', nodes.length > 0);
    $('cluster-legend').innerHTML = nodes.length
        ? '<b>applied</b>: the last log entry the node has applied to its database · <b>lag</b>: entries behind the leader · <b>log</b>: entries still kept (older ones are in the snapshot)'
        : '';
    const leader = nodes.find((n) => n.role === 'leader');
    const html = nodes.map((n) => {
        const role = n.up ? n.role : 'down';
        const cls = role === 'leader' || role === 'follower' ? role : role === 'down' ? 'down' : '';
        const name = n.id || n.addr;
        const pct = leader && leader.applied > 0 && n.up ? Math.max(0, Math.min(100, 100 * n.applied / leader.applied)) : 0;
        const rows = n.up ? [
            ['address', n.addr],
            n.clustered ? ['term', fmt(n.term)] : null,
            ['keys', fmt(n.keys)],
            n.clustered ? ['applied', fmt(n.applied)] : null,
            n.clustered && role !== 'leader' ? ['lag', fmt(n.lag)] : null,
            n.clustered ? ['log', n.logLast ? `${fmt(n.logFirst)} – ${fmt(n.logLast)}` : '—'] : null,
            n.clustered ? ['snapshot', n.snapshot ? fmt(n.snapshot) : '—'] : null,
            n.clustered && n.contact ? ['contact', n.contact] : null,
        ].filter(Boolean) : [['address', n.addr]];
        const actions = [];
        if (info.demo && n.id) {
            actions.push(n.up
                ? `<button class="ghost small danger" data-stop="${esc(n.id)}">Stop</button>`
                : `<button class="ghost small" data-start="${esc(n.id)}">Start</button>`);
        }
        if (n.up && n.clustered) {
            actions.push(`<button class="ghost small" data-snap="${esc(n.addr)}">Snapshot</button>`);
        }
        return `<div class="node ${cls}">
            <div class="node-head"><span class="node-id">${esc(name)}</span><span class="badge ${cls}">${esc(role)}</span></div>
            <dl>${rows.map(([k, v]) => `<dt>${esc(k)}</dt><dd>${esc(v)}</dd>`).join('')}</dl>
            ${n.clustered && n.up ? `<div class="lagbar"><div style="width:${pct}%"></div></div>` : ''}
            ${n.up ? '' : `<div class="err-text">${esc(n.error || 'stopped')}</div>`}
            ${actions.length ? `<div class="node-actions">${actions.join('')}</div>` : ''}
        </div>`;
    });
    $('nodes').innerHTML = html.join('');
}

$('nodes').addEventListener('click', (e) => {
    const b = e.target.closest('button');
    if (!b) return;
    if (b.dataset.stop) act(b, async () => { await StopNode(b.dataset.stop); toast(`${b.dataset.stop} stopped`); pollNodes(); });
    if (b.dataset.start) act(b, async () => { await StartNode(b.dataset.start); toast(`${b.dataset.start} started`); pollNodes(); });
    if (b.dataset.snap) act(b, async () => { toast(await NodeCommand(b.dataset.snap, ['snapshot']) || 'Snapshot taken'); pollNodes(); });
});
$('btn-addnode').addEventListener('click', (e) => act(e.target, async () => {
    e.target.textContent = 'Adding…';
    try {
        const id = await AddDemoNode();
        setInfo(await Info());
        toast(`${id} joined: it receives a snapshot and the log`);
    } finally {
        e.target.textContent = 'Add node';
    }
    pollNodes();
}));

// ---- polling --------------------------------------------------------------

setInterval(() => {
    if (view === 'dashboard') pollStats();
    if (view === 'cluster') pollNodes();
    if (view === 'dashboard' || loadRunning) pollLoad();
}, 1000);

Info().then(setInfo).catch(() => setInfo({mode: ''}));
