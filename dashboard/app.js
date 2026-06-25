/**
 * app.js — OrderFlow Dashboard logic
 *
 * Data sources:
 *   ../data/reports/latest_summary.json  → KPIs + status breakdown
 *   ../data/reports/latest_orders.csv    → Orders table
 *   ../data/reports/notifications.jsonl  → Notification feed
 *
 * Run the Airflow pipeline + daily summary DAG to populate data files.
 * For local testing, seed data by running: python scripts/seed_db.py
 */

'use strict';

// ── Config ────────────────────────────────────────────────────────────────
const SUMMARY_URL       = '../data/reports/latest_summary.json';
const ORDERS_URL        = '../data/reports/latest_orders.csv';
const NOTIFICATIONS_URL = '../data/reports/notifications.jsonl';
const REFRESH_INTERVAL  = 30_000; // 30 seconds

// ── State ─────────────────────────────────────────────────────────────────
let allOrders        = [];
let currentFilter    = 'all';
let statusChart      = null;
let categoryChart    = null;

// ── Chart palette ─────────────────────────────────────────────────────────
const PALETTE = {
  shipped:      { color: '#10b981', dim: 'rgba(16,185,129,0.2)' },
  cancelled:    { color: '#f59e0b', dim: 'rgba(245,158,11,0.2)' },
  fraud_flagged:{ color: '#ef4444', dim: 'rgba(239,68,68,0.2)'  },
  rejected:     { color: '#a855f7', dim: 'rgba(168,85,247,0.2)' },
  fulfilled:    { color: '#3b82f6', dim: 'rgba(59,130,246,0.2)' },
  validated:    { color: '#6366f1', dim: 'rgba(99,102,241,0.2)' },
};

const STAGE_CONFIG = [
  { key: 'shipped',       label: 'Shipped',       icon: '🚚', cls: 'stage-green'  },
  { key: 'fulfilled',     label: 'Fulfilled',      icon: '✅', cls: 'stage-blue'   },
  { key: 'cancelled',     label: 'Cancelled',      icon: '❌', cls: 'stage-yellow' },
  { key: 'fraud_flagged', label: 'Fraud Flagged',  icon: '🚨', cls: 'stage-red'    },
  { key: 'rejected',      label: 'Rejected',       icon: '🛑', cls: 'stage-purple' },
  { key: 'validated',     label: 'In Validation',  icon: '🔍', cls: 'stage-orange' },
];

// ── Helpers ───────────────────────────────────────────────────────────────
function fmtCurrency(n) {
  const num = parseFloat(n) || 0;
  if (num >= 1_000_000) return `₹${(num / 1_000_000).toFixed(1)}M`;
  if (num >= 1_000)     return `₹${(num / 1_000).toFixed(1)}K`;
  return `₹${num.toFixed(0)}`;
}
function fmtNum(n)  { return (parseInt(n) || 0).toLocaleString(); }
function fmtDate(s) {
  if (!s) return '—';
  try {
    return new Date(s).toLocaleTimeString('en-IN', { hour: '2-digit', minute: '2-digit', second: '2-digit' });
  } catch { return s; }
}
function timeAgo(s) {
  if (!s) return '';
  try {
    const diff = (Date.now() - new Date(s).getTime()) / 1000;
    if (diff < 60)   return `${Math.floor(diff)}s ago`;
    if (diff < 3600) return `${Math.floor(diff/60)}m ago`;
    return `${Math.floor(diff/3600)}h ago`;
  } catch { return ''; }
}

// ── CSV Parser ────────────────────────────────────────────────────────────
function parseCSV(text) {
  const lines = text.trim().split('\n');
  if (lines.length < 2) return [];
  const headers = lines[0].split(',').map(h => h.trim().replace(/"/g, ''));
  return lines.slice(1).map(line => {
    const values = line.match(/(".*?"|[^,]+|(?<=,)(?=,)|(?<=,)$|^(?=,))/g) || [];
    const obj = {};
    headers.forEach((h, i) => {
      obj[h] = (values[i] || '').replace(/"/g, '').trim();
    });
    return obj;
  });
}

// ── JSONL Parser ─────────────────────────────────────────────────────────
function parseJSONL(text) {
  return text.trim().split('\n')
    .filter(Boolean)
    .map(line => { try { return JSON.parse(line); } catch { return null; } })
    .filter(Boolean);
}

// ── Fetch with graceful fallback ──────────────────────────────────────────
async function fetchText(url) {
  try {
    const res = await fetch(url + '?t=' + Date.now());
    if (!res.ok) return null;
    return await res.text();
  } catch { return null; }
}

// ── KPI update ────────────────────────────────────────────────────────────
function updateKPIs(summary) {
  const s = summary?.summary || {};
  animateCounter('kpi-total-val',     s.total_orders || 0, false);
  animateCounter('kpi-revenue-val',   s.total_revenue || 0, true);
  animateCounter('kpi-shipped-val',   s.shipped || 0, false);
  animateCounter('kpi-fraud-val',     s.total_fraud || 0, false);
  animateCounter('kpi-cancelled-val', s.cancelled || 0, false);
  animateCounter('kpi-avg-val',       s.avg_order_value || 0, true);
}

function animateCounter(id, target, isCurrency) {
  const el = document.getElementById(id);
  if (!el) return;
  const start = 0;
  const duration = 900;
  const startTime = performance.now();
  const fmt = isCurrency ? fmtCurrency : fmtNum;
  function step(now) {
    const elapsed = now - startTime;
    const progress = Math.min(elapsed / duration, 1);
    const ease = 1 - Math.pow(1 - progress, 3);
    el.textContent = fmt(Math.round(start + (target - start) * ease));
    if (progress < 1) requestAnimationFrame(step);
  }
  requestAnimationFrame(step);
}

// ── Status Donut Chart ────────────────────────────────────────────────────
function updateStatusChart(breakdown, total) {
  const labels   = Object.keys(breakdown);
  const values   = Object.values(breakdown);
  const colors   = labels.map(l => PALETTE[l]?.color || '#6366f1');
  const dimColors = labels.map(l => PALETTE[l]?.dim  || 'rgba(99,102,241,0.2)');

  const donutNum = document.getElementById('donut-num');
  if (donutNum) donutNum.textContent = fmtNum(total);

  const ctx = document.getElementById('statusChart')?.getContext('2d');
  if (!ctx) return;

  if (statusChart) { statusChart.destroy(); }
  statusChart = new Chart(ctx, {
    type: 'doughnut',
    data: {
      labels,
      datasets: [{
        data: values,
        backgroundColor: dimColors,
        borderColor: colors,
        borderWidth: 2,
        hoverBackgroundColor: colors,
        hoverBorderWidth: 0,
        hoverOffset: 8,
      }]
    },
    options: {
      cutout: '68%',
      responsive: true, maintainAspectRatio: false,
      animation: { animateRotate: true, duration: 1000 },
      plugins: {
        legend: {
          position: 'bottom',
          labels: {
            color: '#8b9bbf', padding: 16,
            font: { family: 'Inter', size: 12, weight: '600' },
            usePointStyle: true, pointStyleWidth: 8,
          }
        },
        tooltip: {
          backgroundColor: 'rgba(8,12,20,0.95)',
          borderColor: 'rgba(255,255,255,0.1)',
          borderWidth: 1,
          titleColor: '#f0f4ff',
          bodyColor: '#8b9bbf',
          padding: 12,
          callbacks: {
            label: ctx => ` ${ctx.label}: ${fmtNum(ctx.raw)} orders`
          }
        }
      }
    }
  });
}

// ── Category Bar Chart ────────────────────────────────────────────────────
function updateCategoryChart(orders) {
  const counts = {};
  orders.forEach(o => {
    const name = o.product_name || 'Unknown';
    counts[name] = (counts[name] || 0) + 1;
  });
  const sorted   = Object.entries(counts).sort((a,b) => b[1]-a[1]).slice(0, 8);
  const labels   = sorted.map(([l]) => l.length > 18 ? l.slice(0,17)+'…' : l);
  const values   = sorted.map(([,v]) => v);

  const ctx = document.getElementById('categoryChart')?.getContext('2d');
  if (!ctx) return;

  if (categoryChart) { categoryChart.destroy(); }
  categoryChart = new Chart(ctx, {
    type: 'bar',
    data: {
      labels,
      datasets: [{
        label: 'Orders',
        data: values,
        backgroundColor: 'rgba(99,102,241,0.25)',
        borderColor: '#6366f1',
        borderWidth: 2,
        borderRadius: 6,
        hoverBackgroundColor: 'rgba(99,102,241,0.45)',
      }]
    },
    options: {
      responsive: true, maintainAspectRatio: false,
      animation: { duration: 900 },
      plugins: {
        legend: { display: false },
        tooltip: {
          backgroundColor: 'rgba(8,12,20,0.95)',
          borderColor: 'rgba(255,255,255,0.1)',
          borderWidth: 1,
          titleColor: '#f0f4ff', bodyColor: '#8b9bbf',
          padding: 12,
        }
      },
      scales: {
        x: {
          grid: { display: false },
          ticks: { color: '#8b9bbf', font: { size: 11 }, maxRotation: 30 },
          border: { color: 'rgba(255,255,255,0.06)' },
        },
        y: {
          grid: { color: 'rgba(255,255,255,0.05)' },
          ticks: { color: '#8b9bbf', font: { size: 11 }, stepSize: 1 },
          border: { color: 'rgba(255,255,255,0.06)' },
          beginAtZero: true,
        }
      }
    }
  });
}

// ── Pipeline Stages ───────────────────────────────────────────────────────
function updatePipelineStages(orders) {
  const counts = {};
  orders.forEach(o => {
    const s = o.status || 'unknown';
    counts[s] = (counts[s] || 0) + 1;
  });
  const total = orders.length || 1;
  const container = document.getElementById('pipeline-stages');
  if (!container) return;
  container.innerHTML = STAGE_CONFIG.map(({ key, label, icon, cls }) => {
    const cnt = counts[key] || 0;
    const pct = Math.round((cnt / total) * 100);
    return `
      <div class="stage-card ${cls}" title="${cnt} orders (${pct}%)">
        <span class="stage-icon">${icon}</span>
        <span class="stage-name">${label}</span>
        <span class="stage-count">${fmtNum(cnt)}</span>
        <div class="stage-bar">
          <div class="stage-fill" style="width:${pct}%"></div>
        </div>
      </div>`;
  }).join('');
}

// ── Orders Table ──────────────────────────────────────────────────────────
function renderTable(orders) {
  const tbody = document.getElementById('orders-tbody');
  if (!tbody) return;
  const filtered = currentFilter === 'all'
    ? orders
    : orders.filter(o => o.status === currentFilter);

  if (!filtered.length) {
    tbody.innerHTML = `<tr class="empty-row"><td colspan="8">No orders found for filter "${currentFilter}"</td></tr>`;
    return;
  }

  // Show latest 50
  const rows = filtered.slice(0, 50);
  tbody.innerHTML = rows.map(o => {
    const score = parseFloat(o.fraud_score) || 0;
    const scoreClass = score >= 0.5 ? 'fraud-high' : score >= 0.25 ? 'fraud-mid' : 'fraud-low';
    const statusClass = `status-${(o.status || 'validated').replace(/\s/g, '_')}`;
    const statusLabel = (o.status || '—').replace(/_/g, ' ').replace(/\b\w/g, c => c.toUpperCase());
    const payLabel = (o.payment_method || '').replace(/_/g, ' ').replace(/\b\w/g, c => c.toUpperCase());
    return `
      <tr>
        <td><span class="order-id-cell">${o.order_id || '—'}</span></td>
        <td>${o.product_name || '—'}</td>
        <td style="font-size:12px;color:var(--text-secondary)">${o.customer_email || '—'}</td>
        <td><span class="amount-cell">₹${parseFloat(o.total_amount || 0).toLocaleString('en-IN')}</span></td>
        <td><span class="payment-cell">${payLabel || '—'}</span></td>
        <td><span class="status-pill ${statusClass}">${statusLabel}</span></td>
        <td><span class="fraud-score ${scoreClass}">${score.toFixed(3)}</span></td>
        <td style="font-size:12px;color:var(--text-muted)">${fmtDate(o.order_timestamp)}</td>
      </tr>`;
  }).join('');
}

window.filterTable = function(filter, btn) {
  currentFilter = filter;
  document.querySelectorAll('.filter-btn').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  renderTable(allOrders);
};

// ── Notifications ─────────────────────────────────────────────────────────
function renderNotifications(notifs) {
  const list = document.getElementById('notif-list');
  const count = document.getElementById('notif-count');
  if (!list) return;

  if (count) count.textContent = `${notifs.length} events`;

  if (!notifs.length) {
    list.innerHTML = '<div class="notif-empty">No notifications yet. Run the pipeline!</div>';
    return;
  }

  // Show latest 30, newest first
  const shown = [...notifs].reverse().slice(0, 30);
  list.innerHTML = shown.map(n => `
    <div class="notif-item">
      <div class="notif-dot notif-dot-${n.level || 'INFO'}"></div>
      <div class="notif-body">
        <div class="notif-event">${n.event || 'EVENT'}</div>
        <div class="notif-msg">${n.message || ''}</div>
        <div class="notif-meta">${n.order_id ? `Order: ${n.order_id}` : ''} ${n.customer_email ? `· ${n.customer_email}` : ''}</div>
      </div>
      <span class="notif-time">${timeAgo(n.timestamp)}</span>
    </div>
  `).join('');
}

// ── Status badge ──────────────────────────────────────────────────────────
function setStatus(ok) {
  const badge = document.getElementById('status-badge');
  const text  = document.getElementById('status-text');
  if (!badge || !text) return;
  if (ok) {
    badge.style.background   = 'rgba(16,185,129,0.1)';
    badge.style.borderColor  = 'rgba(16,185,129,0.3)';
    badge.style.color        = '#10b981';
    text.textContent = 'Live';
  } else {
    badge.style.background   = 'rgba(245,158,11,0.1)';
    badge.style.borderColor  = 'rgba(245,158,11,0.3)';
    badge.style.color        = '#f59e0b';
    text.textContent = 'Awaiting data…';
  }
}

// ── Build mock summary from orders if JSON not found ──────────────────────
function buildMockSummary(orders) {
  const counts = {};
  let revenue = 0;
  orders.forEach(o => {
    const s = o.status || 'unknown';
    counts[s] = (counts[s] || 0) + 1;
    if (s === 'shipped') revenue += parseFloat(o.total_amount || 0);
  });
  return {
    summary: {
      total_orders:    orders.length,
      total_revenue:   revenue,
      shipped:         counts['shipped'] || 0,
      cancelled:       counts['cancelled'] || 0,
      fraud_flagged:   counts['fraud_flagged'] || 0,
      rejected:        counts['rejected'] || 0,
      total_fraud:     counts['fraud_flagged'] || 0,
      avg_order_value: orders.length > 0 ? revenue / orders.length : 0,
    },
    status_breakdown: counts,
  };
}

// ── Master load function ──────────────────────────────────────────────────
async function loadData() {
  const btn = document.getElementById('btn-refresh');
  if (btn) { btn.textContent = '⟳ Loading…'; btn.disabled = true; }

  try {
    // Load all data sources in parallel
    const [summaryText, ordersText, notifsText] = await Promise.all([
      fetchText(SUMMARY_URL),
      fetchText(ORDERS_URL),
      fetchText(NOTIFICATIONS_URL),
    ]);

    let summary = null;
    if (summaryText) {
      try { summary = JSON.parse(summaryText); } catch {}
    }

    if (ordersText) {
      allOrders = parseCSV(ordersText);
    }

    if (!summary && allOrders.length) {
      summary = buildMockSummary(allOrders);
    }

    const notifs = notifsText ? parseJSONL(notifsText) : [];

    const hasData = allOrders.length > 0 || summary !== null;
    setStatus(hasData);

    if (summary) {
      updateKPIs(summary);
      const breakdown = summary.status_breakdown || summary.summary?.status_breakdown || {};
      const bk = Object.keys(breakdown).length > 0 ? breakdown : {
        shipped:       summary.summary?.shipped || 0,
        cancelled:     summary.summary?.cancelled || 0,
        fraud_flagged: summary.summary?.fraud_flagged || 0,
        rejected:      summary.summary?.rejected || 0,
      };
      updateStatusChart(bk, summary.summary?.total_orders || allOrders.length);
    }

    if (allOrders.length) {
      updateCategoryChart(allOrders);
      updatePipelineStages(allOrders);
      renderTable(allOrders);
    }

    renderNotifications(notifs);

    const lastUpdated = document.getElementById('last-updated');
    if (lastUpdated) lastUpdated.textContent = new Date().toLocaleTimeString('en-IN');

  } finally {
    if (btn) { btn.textContent = 'Refresh Now'; btn.disabled = false; }
  }
}

// ── Inject demo data when no files exist ─────────────────────────────────
function injectDemoData() {
  const STATUSES = ['shipped','shipped','shipped','cancelled','fraud_flagged','rejected','fulfilled'];
  const PRODUCTS = ['iPhone 15 Pro','Sony WH-1000XM5','HP Laptop 15s','Nike Air Max','Kindle Paperwhite','Samsung Galaxy S24','Canon EOS R50'];
  const PAYMENTS = ['credit_card','upi','debit_card','net_banking','wallet','cod'];
  const orders = Array.from({ length: 60 }, (_, i) => ({
    order_id:       `ORD-DEMO${String(i+1).padStart(4,'0')}`,
    product_name:    PRODUCTS[i % PRODUCTS.length],
    customer_email:  `user${i+1}@example.com`,
    total_amount:    (Math.random() * 80000 + 1000).toFixed(2),
    payment_method:  PAYMENTS[i % PAYMENTS.length],
    status:          STATUSES[i % STATUSES.length],
    fraud_score:     (Math.random() * 0.9).toFixed(3),
    order_timestamp: new Date(Date.now() - Math.random() * 3600000 * 12).toISOString(),
  }));

  allOrders = orders;
  const summary = buildMockSummary(orders);
  updateKPIs(summary);
  const bk = summary.status_breakdown;
  updateStatusChart(bk, orders.length);
  updateCategoryChart(orders);
  updatePipelineStages(orders);
  renderTable(orders);
  renderNotifications([
    { timestamp: new Date().toISOString(), event: 'DEMO_MODE', message: 'Dashboard running in demo mode. Run the Airflow pipeline to see live data.', level: 'WARNING', order_id: null, customer_email: null },
    { timestamp: new Date(Date.now()-60000).toISOString(), event: 'ORDER_SHIPPED', message: 'ORD-DEMO0001 — iPhone 15 Pro has been shipped!', level: 'INFO', order_id: 'ORD-DEMO0001', customer_email: 'user1@example.com' },
    { timestamp: new Date(Date.now()-120000).toISOString(), event: 'FRAUD_ALERT', message: 'High fraud score detected on ORD-DEMO0006', level: 'WARNING', order_id: 'ORD-DEMO0006', customer_email: 'user6@mailinator.com' },
  ]);

  const lastUpdated = document.getElementById('last-updated');
  if (lastUpdated) lastUpdated.textContent = 'Demo mode';
  setStatus(true);
}

// ── Init ──────────────────────────────────────────────────────────────────
async function init() {
  await loadData();
  // If no real data loaded, show demo
  if (!allOrders.length) injectDemoData();
  // Auto-refresh
  setInterval(loadData, REFRESH_INTERVAL);
}

document.addEventListener('DOMContentLoaded', init);
