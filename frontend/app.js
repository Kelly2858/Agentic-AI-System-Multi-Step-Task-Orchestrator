/**
 * Agentic AI — Frontend App
 * SSE streaming, file upload, pipeline visualization.
 */

const state = {
    isProcessing: false,
    taskId: null,
    steps: [],
    stepOutputs: {},
    startTime: null,
    timerInterval: null,
    totalSteps: 0,
    completedSteps: 0,
    selectedFile: null,
};

const API_BASE = window.location.origin;

const el = (id) => document.getElementById(id);

// ── Init ──────────────────────────────────────────────────────────────────
document.addEventListener('DOMContentLoaded', () => {
    el('task-input').addEventListener('input', () => {
        el('char-count').textContent = el('task-input').value.length;
    });
    el('task-input').addEventListener('keydown', (e) => {
        if (e.ctrlKey && e.key === 'Enter') submitTask();
    });

    // File input
    el('file-input').addEventListener('change', handleFileSelect);

    // Drag & drop
    const uploadArea = el('upload-area');
    uploadArea.addEventListener('dragover', (e) => { e.preventDefault(); uploadArea.classList.add('drag-over'); });
    uploadArea.addEventListener('dragleave', () => uploadArea.classList.remove('drag-over'));
    uploadArea.addEventListener('drop', (e) => {
        e.preventDefault();
        uploadArea.classList.remove('drag-over');
        if (e.dataTransfer.files.length) {
            el('file-input').files = e.dataTransfer.files;
            handleFileSelect();
        }
    });

    checkHealth();
    setInterval(checkHealth, 30000);
});

// ── Health ─────────────────────────────────────────────────────────────────
async function checkHealth() {
    try {
        const res = await fetch(`${API_BASE}/health`);
        const data = await res.json();
        const dot = el('system-status').querySelector('.status-dot');
        const text = el('system-status').querySelector('.status-text');
        dot.className = data.status === 'healthy' ? 'status-dot connected' : 'status-dot';
        text.textContent = data.status === 'healthy' ? 'Online' : 'Ready';
    } catch {
        el('system-status').querySelector('.status-dot').className = 'status-dot error';
        el('system-status').querySelector('.status-text').textContent = 'Offline';
    }
}

// ── File Handling ──────────────────────────────────────────────────────────
function handleFileSelect() {
    const file = el('file-input').files[0];
    if (!file) return;
    if (file.size > 10 * 1024 * 1024) {
        alert('File too large (max 10MB)');
        el('file-input').value = '';
        return;
    }
    state.selectedFile = file;
    el('file-name').textContent = file.name;
    el('file-size').textContent = formatSize(file.size);
    el('upload-area').style.display = 'none';
    el('file-preview').style.display = 'flex';
}

function removeFile() {
    state.selectedFile = null;
    el('file-input').value = '';
    el('upload-area').style.display = 'block';
    el('file-preview').style.display = 'none';
}

function formatSize(bytes) {
    if (bytes < 1024) return bytes + ' B';
    if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(1) + ' KB';
    return (bytes / (1024 * 1024)).toFixed(1) + ' MB';
}

// ── Submit ─────────────────────────────────────────────────────────────────
async function submitTask() {
    const task = el('task-input').value.trim();
    if (!task || task.length < 10) {
        shakeElement(el('task-input'));
        return;
    }
    if (state.isProcessing) return;

    state.isProcessing = true;
    state.steps = [];
    state.stepOutputs = {};
    state.completedSteps = 0;
    state.totalSteps = 0;

    const btn = el('submit-btn');
    btn.disabled = true;
    btn.querySelector('.btn-text').textContent = 'Processing...';
    btn.querySelector('.btn-icon').style.display = 'none';
    btn.querySelector('.btn-loader').style.display = 'block';

    el('pipeline-section').style.display = 'block';
    el('results-section').style.display = 'none';
    el('steps-timeline').innerHTML = '';
    updateProgress(0);

    state.startTime = Date.now();
    state.timerInterval = setInterval(updateTimer, 100);

    el('pipeline-section').scrollIntoView({ behavior: 'smooth', block: 'start' });

    try {
        let response;

        if (state.selectedFile) {
            // Upload with file
            const formData = new FormData();
            formData.append('task', task);
            formData.append('file', state.selectedFile);
            response = await fetch(`${API_BASE}/api/task/upload`, {
                method: 'POST',
                body: formData,
            });
        } else {
            // Text-only task
            response = await fetch(`${API_BASE}/api/task`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ task }),
            });
        }

        if (!response.ok) throw new Error(`HTTP ${response.status}`);

        state.taskId = response.headers.get('X-Task-ID');

        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = '';

        while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            buffer += decoder.decode(value, { stream: true });
            const events = buffer.split('\n\n');
            buffer = events.pop();
            for (const ev of events) {
                if (ev.trim()) processSSE(ev);
            }
        }
        if (buffer.trim()) processSSE(buffer);
    } catch (err) {
        el('pipeline-status').textContent = `Error: ${err.message}`;
        showError(err.message);
    } finally {
        finishProcessing();
    }
}

// ── SSE Processing ─────────────────────────────────────────────────────────
function processSSE(eventStr) {
    const lines = eventStr.split('\n');
    let eventType = '', data = '';
    for (const line of lines) {
        if (line.startsWith('event: ')) eventType = line.slice(7).trim();
        else if (line.startsWith('data: ')) data = line.slice(6);
    }
    if (!data) return;
    let parsed;
    try { parsed = JSON.parse(data); } catch { return; }

    const handler = {
        status: () => {
            el('pipeline-status').textContent = parsed.data;
            if (parsed.total_steps > 0) state.totalSteps = parsed.total_steps;
        },
        step_plan: () => {
            let d = typeof parsed.data === 'string' ? JSON.parse(parsed.data) : parsed.data;
            state.steps.push(d);
            state.totalSteps = parsed.total_steps || state.steps.length;
            addStep(d);
        },
        step_complete: () => {
            state.completedSteps++;
            state.stepOutputs[parsed.step_id] = parsed.data;
            updateStep(parsed.step_number, 'completed', parsed.data);
            const pct = state.totalSteps > 0 ? Math.round((state.completedSteps / state.totalSteps) * 100) : 0;
            updateProgress(pct);
            el('pipeline-status').textContent = `Step ${parsed.step_number} done (${state.completedSteps}/${state.totalSteps})`;
        },
        step_error: () => {
            state.completedSteps++;
            updateStep(parsed.step_number, 'failed', parsed.data);
            const pct = state.totalSteps > 0 ? Math.round((state.completedSteps / state.totalSteps) * 100) : 0;
            updateProgress(pct);
        },
        done: () => {
            let d = typeof parsed.data === 'string' ? JSON.parse(parsed.data) : parsed.data;
            updateProgress(100);
            el('pipeline-status').textContent = '✨ Complete!';
            showResults(d);
        },
        error: () => {
            el('pipeline-status').textContent = `❌ ${parsed.data}`;
            showError(parsed.data);
        },
    };
    (handler[eventType || parsed.event_type] || (() => {}))();
}

// ── Timeline ───────────────────────────────────────────────────────────────
function addStep(s) {
    const timeline = el('steps-timeline');
    const isLast = s.step_number === state.totalSteps;
    const div = document.createElement('div');
    div.className = 'step-item';
    div.id = `step-${s.step_number}`;
    div.style.animationDelay = `${(s.step_number - 1) * 0.08}s`;
    const icon = { retriever: '🔍', analyzer: '📊', writer: '✍️', summarizer: '📝' }[s.agent_type] || '🤖';
    div.innerHTML = `
        <div class="step-line">
            <div class="step-dot" id="step-dot-${s.step_number}">${s.step_number}</div>
            ${!isLast ? `<div class="step-connector" id="step-conn-${s.step_number}"></div>` : ''}
        </div>
        <div class="step-body">
            <div class="step-header">
                <span class="step-agent-badge badge-${s.agent_type}">${icon} ${s.agent_type}</span>
            </div>
            <p class="step-description">${esc(s.description)}</p>
            <div id="step-output-${s.step_number}"></div>
        </div>`;
    timeline.appendChild(div);
}

function updateStep(num, status, data) {
    const dot = el(`step-dot-${num}`);
    const conn = el(`step-conn-${num}`);
    const out = el(`step-output-${num}`);
    if (dot) { dot.className = `step-dot ${status}`; dot.innerHTML = status === 'completed' ? '✓' : '✗'; }
    if (conn && status === 'completed') conn.className = 'step-connector completed';
    if (out && data) {
        if (status === 'completed') {
            const t = data.length > 400 ? data.substring(0, 400) + '...' : data;
            out.innerHTML = `<div class="step-output">${esc(t)}</div>`;
        } else {
            out.innerHTML = `<div class="step-error">⚠️ ${esc(data)}</div>`;
        }
    }
    if (status === 'completed') {
        const next = el(`step-dot-${num + 1}`);
        if (next && !next.classList.contains('completed')) next.className = 'step-dot processing';
    }
}

// ── Results ────────────────────────────────────────────────────────────────
function showResults(d) {
    el('results-section').style.display = 'block';
    el('result-content').innerHTML = fmtMd(d.final_output || 'No output.');
    const dur = d.duration_seconds || ((Date.now() - state.startTime) / 1000).toFixed(1);
    el('result-meta').textContent = `${dur}s · ${d.completed_steps || state.completedSteps} steps`;
    el('stats-grid').innerHTML = `
        <div class="stat-item"><div class="stat-value">${d.total_steps || state.totalSteps}</div><div class="stat-label">Steps</div></div>
        <div class="stat-item"><div class="stat-value">${dur}s</div><div class="stat-label">Duration</div></div>
        <div class="stat-item"><div class="stat-value">${d.batches_used || '—'}</div><div class="stat-label">Batches</div></div>
        <div class="stat-item"><div class="stat-value">${Math.round((d.final_output || '').length / 100) / 10}k</div><div class="stat-label">Chars</div></div>`;
    setTimeout(() => el('results-section').scrollIntoView({ behavior: 'smooth' }), 200);
}

function showError(msg) {
    el('results-section').style.display = 'block';
    el('result-content').innerHTML = `<div style="color:var(--red)">❌ ${esc(msg)}</div>`;
    el('result-meta').textContent = 'Failed';
    el('stats-grid').innerHTML = '';
}

// ── Helpers ────────────────────────────────────────────────────────────────
function updateProgress(p) { el('progress-fill').style.width = `${p}%`; el('progress-text').textContent = `${p}%`; }
function updateTimer() { if (state.startTime) el('pipeline-timer').textContent = `${((Date.now() - state.startTime) / 1000).toFixed(1)}s`; }
function finishProcessing() {
    state.isProcessing = false;
    clearInterval(state.timerInterval);
    const btn = el('submit-btn');
    btn.disabled = false;
    btn.querySelector('.btn-text').textContent = 'Execute';
    btn.querySelector('.btn-icon').style.display = 'inline';
    btn.querySelector('.btn-loader').style.display = 'none';
}
function resetUI() {
    el('pipeline-section').style.display = 'none';
    el('results-section').style.display = 'none';
    el('steps-timeline').innerHTML = '';
    el('task-input').value = '';
    el('char-count').textContent = '0';
    updateProgress(0);
    el('pipeline-timer').textContent = '0.0s';
    removeFile();
    state.steps = [];
    state.stepOutputs = {};
    state.completedSteps = 0;
    state.totalSteps = 0;
    el('input-section').scrollIntoView({ behavior: 'smooth' });
}
function useExample(btn) {
    const text = btn.textContent.replace(/^[^\s]+\s/, '').trim();
    el('task-input').value = text;
    el('char-count').textContent = text.length;
}
function copyResult() {
    navigator.clipboard.writeText(el('result-content').innerText).then(() => {
        el('copy-btn').textContent = '✅ Copied!';
        setTimeout(() => el('copy-btn').textContent = '📋 Copy', 2000);
    });
}
function shakeElement(e) {
    e.style.animation = 'none'; e.offsetHeight;
    e.style.animation = 'shake .4s ease';
    e.style.borderColor = 'var(--red)';
    setTimeout(() => { e.style.borderColor = ''; e.style.animation = ''; }, 1000);
}
function esc(t) { const d = document.createElement('div'); d.textContent = t; return d.innerHTML; }
function fmtMd(t) {
    let h = esc(t);
    h = h.replace(/^### (.+)$/gm, '<h3>$1</h3>');
    h = h.replace(/^## (.+)$/gm, '<h2>$1</h2>');
    h = h.replace(/^# (.+)$/gm, '<h1>$1</h1>');
    h = h.replace(/\*\*(.+?)\*\*/g, '<strong>$1</strong>');
    h = h.replace(/\*(.+?)\*/g, '<em>$1</em>');
    h = h.replace(/^[-*] (.+)$/gm, '<li>$1</li>');
    h = h.replace(/\n\n/g, '</p><p>');
    h = h.replace(/\n/g, '<br>');
    return `<p>${h}</p>`;
}

// Shake animation
const s = document.createElement('style');
s.textContent = `@keyframes shake{0%,100%{transform:translateX(0)}20%{transform:translateX(-5px)}40%{transform:translateX(5px)}60%{transform:translateX(-3px)}80%{transform:translateX(3px)}}`;
document.head.appendChild(s);
