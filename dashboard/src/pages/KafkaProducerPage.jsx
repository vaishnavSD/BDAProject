/**
 * KafkaProducerPage.jsx
 * ─────────────────────────────────────────────────────────────────────────────
 * Live Kafka event publisher — lets warehouse operators manually push
 * ORDER, SHIPMENT, and DISPATCH events directly to Kafka topics.
 *
 * Layout:
 *   Top bar   — Kafka broker status + topic cards
 *   Three tabs — one per event type (Order / Shipment / Dispatch)
 *   Each tab:
 *     Left   — form with all required fields
 *     Right  — scrollable event log of published messages (this session)
 *
 * Flow:
 *   Fill form → Submit → POST /kafka/publish/<type>
 *   → Spark Structured Streaming picks it up within 10 s
 *   → Alert appears in the Alerts page (if threshold breached)
 */

import { useState, useEffect, useCallback, useRef } from 'react';
import {
  fetchKafkaStatus, fetchKafkaTopics,
  publishOrder, publishShipment, publishDispatch,
} from '../services/api';

// ── Colour tokens ──────────────────────────────────────────────────────────────
const C = {
  bg:        '#0f172a',
  surface:   '#1e293b',
  border:    '#334155',
  primary:   '#38bdf8',
  success:   '#22c55e',
  warning:   '#f59e0b',
  error:     '#ef4444',
  muted:     '#64748b',
  text:      '#f1f5f9',
  textDim:   '#94a3b8',
};

// ── Shared input style ────────────────────────────────────────────────────────
const INPUT = {
  background: C.bg, border: `1px solid ${C.border}`, borderRadius: 6,
  color: C.text, padding: '8px 12px', fontSize: 13, outline: 'none',
  width: '100%', transition: 'border-color 0.15s',
};

const SELECT = { ...INPUT, cursor: 'pointer' };

const LABEL = {
  display: 'block', fontSize: 11, fontWeight: 600,
  color: C.muted, marginBottom: 4, textTransform: 'uppercase', letterSpacing: '0.05em',
};

function Field({ label, children }) {
  return (
    <div style={{ marginBottom: 14 }}>
      <label style={LABEL}>{label}</label>
      {children}
    </div>
  );
}

// ── Status pill ───────────────────────────────────────────────────────────────
function StatusPill({ connected }) {
  return (
    <span style={{
      display: 'inline-flex', alignItems: 'center', gap: 6,
      padding: '4px 12px', borderRadius: 999, fontSize: 12, fontWeight: 600,
      background: connected ? 'rgba(34,197,94,0.15)' : 'rgba(239,68,68,0.15)',
      color: connected ? C.success : C.error,
      border: `1px solid ${connected ? C.success : C.error}`,
    }}>
      <span style={{
        width: 7, height: 7, borderRadius: '50%',
        background: connected ? C.success : C.error,
        boxShadow: connected ? `0 0 6px ${C.success}` : 'none',
        animation: connected ? 'pulse 2s infinite' : 'none',
      }} />
      {connected ? 'Broker Connected' : 'Broker Offline'}
    </span>
  );
}

// ── Topic card ────────────────────────────────────────────────────────────────
function TopicCard({ topic, partitions, error }) {
  const ok = error === 0;
  return (
    <div style={{
      background: C.surface, border: `1px solid ${C.border}`,
      borderRadius: 8, padding: '10px 14px', minWidth: 180,
    }}>
      <div style={{ fontSize: 11, color: C.muted, fontWeight: 600, marginBottom: 4 }}>TOPIC</div>
      <div style={{ fontSize: 12, color: C.primary, fontWeight: 600, marginBottom: 4, wordBreak: 'break-all' }}>
        {topic}
      </div>
      <div style={{ display: 'flex', gap: 8, fontSize: 11 }}>
        <span style={{ color: C.textDim }}>{partitions} partition{partitions !== 1 ? 's' : ''}</span>
        <span style={{ color: ok ? C.success : C.warning }}>{ok ? '✓ OK' : '⚠ No data'}</span>
      </div>
    </div>
  );
}

// ── Event log entry ───────────────────────────────────────────────────────────
function LogEntry({ entry }) {
  const [expanded, setExpanded] = useState(false);
  const isErr = entry.type === 'error';
  return (
    <div style={{
      borderLeft: `3px solid ${isErr ? C.error : C.success}`,
      background: isErr ? 'rgba(239,68,68,0.06)' : 'rgba(34,197,94,0.06)',
      borderRadius: '0 6px 6px 0', padding: '8px 12px', marginBottom: 6,
      cursor: 'pointer',
    }} onClick={() => setExpanded(e => !e)}>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
        <div style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
          <span style={{ fontSize: 11, fontWeight: 700, color: isErr ? C.error : C.success }}>
            {isErr ? '✗ FAILED' : '✓ SENT'}
          </span>
          <span style={{ fontSize: 11, color: C.muted }}>
            {entry.tab.toUpperCase()}
          </span>
          {!isErr && entry.delivery && (
            <span style={{ fontSize: 11, color: C.textDim }}>
              partition={entry.delivery.partition} offset={entry.delivery.offset}
            </span>
          )}
        </div>
        <span style={{ fontSize: 10, color: C.muted }}>{entry.time}</span>
      </div>
      {isErr && (
        <div style={{ fontSize: 11, color: C.error, marginTop: 4 }}>{entry.message}</div>
      )}
      {!isErr && expanded && (
        <pre style={{
          marginTop: 8, fontSize: 11, color: C.textDim,
          background: C.bg, borderRadius: 4, padding: 8,
          overflowX: 'auto', whiteSpace: 'pre-wrap', wordBreak: 'break-all',
        }}>
          {JSON.stringify(entry.payload, null, 2)}
        </pre>
      )}
      {!isErr && !expanded && (
        <div style={{ fontSize: 11, color: C.muted, marginTop: 2 }}>
          {entry.summary} · click to expand
        </div>
      )}
    </div>
  );
}

// ── Tab button ────────────────────────────────────────────────────────────────
function TabBtn({ active, onClick, children, color }) {
  return (
    <button onClick={onClick} style={{
      background: active ? `${color}20` : 'transparent',
      border: `1px solid ${active ? color : C.border}`,
      borderRadius: 6, padding: '7px 20px',
      color: active ? color : C.textDim,
      fontSize: 13, fontWeight: active ? 700 : 400,
      cursor: 'pointer', transition: 'all 0.15s',
    }}>
      {children}
    </button>
  );
}

// ── Main component ────────────────────────────────────────────────────────────
export default function KafkaProducerPage() {
  const [tab, setTab]           = useState('order');
  const [connected, setConnected] = useState(false);
  const [topics, setTopics]     = useState([]);
  const [log, setLog]           = useState([]);
  const [sending, setSending]   = useState(false);
  const logRef = useRef(null);

  // Scroll log to bottom on new entry
  useEffect(() => {
    if (logRef.current) logRef.current.scrollTop = logRef.current.scrollHeight;
  }, [log]);

  // Poll broker status every 15 s
  useEffect(() => {
    const check = async () => {
      try {
        const r = await fetchKafkaStatus();
        setConnected(r.data.connected);
      } catch { setConnected(false); }
    };
    check();
    const t = setInterval(check, 15000);
    return () => clearInterval(t);
  }, []);

  // Load topics once
  useEffect(() => {
    fetchKafkaTopics()
      .then(r => setTopics(r.data.topics || []))
      .catch(() => {});
  }, []);

  const addLog = useCallback((type, tab, data) => {
    const now = new Date().toLocaleTimeString();
    setLog(prev => [
      ...prev,
      type === 'error'
        ? { type: 'error', tab, message: data, time: now }
        : {
            type: 'success', tab,
            delivery: data.delivery,
            payload:  data.event,
            summary:  buildSummary(tab, data.event),
            time: now,
          },
    ].slice(-100));
  }, []);

  function buildSummary(tab, evt) {
    if (tab === 'order')    return `${evt.product_id} · ${evt.store_id} · qty ${evt.quantity_ordered}`;
    if (tab === 'shipment') return `${evt.shipment_id} · ${evt.shipment_status} · ${evt.product_id}`;
    if (tab === 'dispatch') return `${evt.product_id} · ${evt.from_store_id}→${evt.to_store_id} · qty ${evt.quantity_dispatched}`;
    return '';
  }

  const handleSubmit = async (formData) => {
    setSending(true);
    try {
      let res;
      if (tab === 'order')    res = await publishOrder(formData);
      if (tab === 'shipment') res = await publishShipment(formData);
      if (tab === 'dispatch') res = await publishDispatch(formData);
      addLog('success', tab, res.data);
    } catch (err) {
      const msg = err.response?.data?.detail || err.message || 'Unknown error';
      addLog('error', tab, msg);
    } finally {
      setSending(false);
    }
  };

  const TAB_COLOR = { order: C.primary, shipment: '#818cf8', dispatch: '#34d399' };

  return (
    <div>
      {/* Page header */}
      <div style={{ display: 'flex', alignItems: 'center', gap: 16, marginBottom: 24, flexWrap: 'wrap' }}>
        <div>
          <h2 style={{ fontSize: 20, fontWeight: 700, color: C.text, marginBottom: 2 }}>
            Kafka Event Producer
          </h2>
          <p style={{ fontSize: 13, color: C.muted }}>
            Publish live inventory events directly to Kafka topics.
            Spark Structured Streaming picks them up within ~10 seconds.
          </p>
        </div>
        <div style={{ marginLeft: 'auto' }}>
          <StatusPill connected={connected} />
        </div>
      </div>

      {/* Topic cards */}
      {topics.length > 0 && (
        <div style={{ display: 'flex', gap: 12, marginBottom: 24, flexWrap: 'wrap' }}>
          {topics.map(t => (
            <TopicCard key={t.topic} topic={t.topic} partitions={t.partitions} error={t.error_code} />
          ))}
        </div>
      )}

      {/* Offline warning */}
      {!connected && (
        <div style={{
          background: 'rgba(239,68,68,0.1)', border: `1px solid ${C.error}`,
          borderRadius: 8, padding: '10px 16px', marginBottom: 20,
          color: C.error, fontSize: 13,
        }}>
          ⚠ Kafka broker is not reachable. Make sure Docker is running and the
          stack is started (<code>make up</code>). Events cannot be published until the
          broker is online.
        </div>
      )}

      {/* Tab bar */}
      <div style={{ display: 'flex', gap: 8, marginBottom: 20 }}>
        <TabBtn active={tab === 'order'}    onClick={() => setTab('order')}    color={TAB_COLOR.order}>
          📦 Order Event
        </TabBtn>
        <TabBtn active={tab === 'shipment'} onClick={() => setTab('shipment')} color={TAB_COLOR.shipment}>
          🚚 Shipment Update
        </TabBtn>
        <TabBtn active={tab === 'dispatch'} onClick={() => setTab('dispatch')} color={TAB_COLOR.dispatch}>
          🏭 Dispatch Event
        </TabBtn>
      </div>

      {/* Two-column layout: form + log */}
      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 20, alignItems: 'start' }}>

        {/* ── FORM ────────────────────────────────────────────────────────── */}
        <div style={{
          background: C.surface, border: `1px solid ${C.border}`,
          borderRadius: 10, padding: 24,
        }}>
          <div style={{
            fontSize: 13, fontWeight: 700, color: TAB_COLOR[tab],
            marginBottom: 20, display: 'flex', alignItems: 'center', gap: 8,
          }}>
            <span style={{
              width: 8, height: 8, borderRadius: '50%',
              background: TAB_COLOR[tab], display: 'inline-block',
            }} />
            {tab === 'order'    && 'New Order Event → inventory-live-orders'}
            {tab === 'shipment' && 'Shipment Update → inventory-live-shipments'}
            {tab === 'dispatch' && 'Dispatch Event → inventory-live-dispatches'}
          </div>

          {tab === 'order'    && <OrderForm    onSubmit={handleSubmit} sending={sending} />}
          {tab === 'shipment' && <ShipmentForm onSubmit={handleSubmit} sending={sending} />}
          {tab === 'dispatch' && <DispatchForm onSubmit={handleSubmit} sending={sending} />}
        </div>

        {/* ── EVENT LOG ───────────────────────────────────────────────────── */}
        <div style={{
          background: C.surface, border: `1px solid ${C.border}`,
          borderRadius: 10, padding: 20,
          display: 'flex', flexDirection: 'column', minHeight: 400,
        }}>
          <div style={{
            display: 'flex', justifyContent: 'space-between',
            alignItems: 'center', marginBottom: 14,
          }}>
            <div style={{ fontSize: 13, fontWeight: 700, color: C.text }}>
              Published Events
              {log.length > 0 && (
                <span style={{
                  marginLeft: 8, background: C.border, color: C.textDim,
                  borderRadius: 999, fontSize: 11, padding: '1px 7px',
                }}>{log.length}</span>
              )}
            </div>
            {log.length > 0 && (
              <button onClick={() => setLog([])} style={{
                background: 'none', border: `1px solid ${C.border}`,
                borderRadius: 5, color: C.muted, fontSize: 11,
                padding: '3px 10px', cursor: 'pointer',
              }}>Clear</button>
            )}
          </div>

          <div ref={logRef} style={{
            flex: 1, overflowY: 'auto', maxHeight: 480,
          }}>
            {log.length === 0 ? (
              <div style={{
                display: 'flex', flexDirection: 'column', alignItems: 'center',
                justifyContent: 'center', height: 200, color: C.muted, fontSize: 13,
              }}>
                <div style={{ fontSize: 32, marginBottom: 8 }}>📡</div>
                <div>No events published yet this session.</div>
                <div style={{ fontSize: 12, marginTop: 4 }}>
                  Fill the form and click Publish.
                </div>
              </div>
            ) : (
              [...log].reverse().map((entry, i) => <LogEntry key={i} entry={entry} />)
            )}
          </div>

          {/* Pipeline trace */}
          {log.some(e => e.type === 'success') && (
            <div style={{
              marginTop: 14, padding: '10px 12px',
              background: C.bg, borderRadius: 8,
              border: `1px solid ${C.border}`,
              fontSize: 11, color: C.muted, lineHeight: 1.8,
            }}>
              <div style={{ fontWeight: 700, color: C.textDim, marginBottom: 4 }}>Pipeline trace</div>
              <div>
                Dashboard Form → <span style={{ color: C.primary }}>POST /kafka/publish/*</span>
              </div>
              <div>
                FastAPI → <span style={{ color: '#818cf8' }}>KafkaProducer.send()</span> → Kafka Topic
              </div>
              <div>
                Kafka → <span style={{ color: '#34d399' }}>Spark Structured Streaming</span> (10s trigger)
              </div>
              <div>
                Spark → <span style={{ color: '#fb923c' }}>PostgreSQL</span> (stream tables + alerts)
              </div>
              <div>
                FastAPI WebSocket → <span style={{ color: '#f472b6' }}>Alerts page</span> (live push)
              </div>
            </div>
          )}
        </div>
      </div>

      {/* Pulse animation */}
      <style>{`
        @keyframes pulse {
          0%, 100% { opacity: 1; }
          50% { opacity: 0.4; }
        }
      `}</style>
    </div>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// OrderForm
// ─────────────────────────────────────────────────────────────────────────────
function OrderForm({ onSubmit, sending }) {
  const [form, setForm] = useState({
    product_id:       'PRD0001',
    store_id:         'STR001',
    supplier_id:      'SUP001',
    quantity_ordered: 10,
    unit_price:       299.99,
    order_status:     'PENDING',
    source_system:    'DASHBOARD',
  });

  const set = (k, v) => setForm(f => ({ ...f, [k]: v }));

  const handleSubmit = (e) => {
    e.preventDefault();
    onSubmit({
      ...form,
      quantity_ordered: parseInt(form.quantity_ordered, 10),
      unit_price:       parseFloat(form.unit_price),
    });
  };

  return (
    <form onSubmit={handleSubmit}>
      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 0 }}>
        <div style={{ paddingRight: 8 }}>
          <Field label="Product ID">
            <input style={INPUT} value={form.product_id}
              onChange={e => set('product_id', e.target.value)}
              placeholder="PRD0001" required />
          </Field>
        </div>
        <div style={{ paddingLeft: 8 }}>
          <Field label="Store ID">
            <input style={INPUT} value={form.store_id}
              onChange={e => set('store_id', e.target.value)}
              placeholder="STR001" required />
          </Field>
        </div>
      </div>

      <Field label="Supplier ID">
        <input style={INPUT} value={form.supplier_id}
          onChange={e => set('supplier_id', e.target.value)}
          placeholder="SUP001" required />
      </Field>

      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 0 }}>
        <div style={{ paddingRight: 8 }}>
          <Field label="Quantity Ordered">
            <input style={INPUT} type="number" min={1} value={form.quantity_ordered}
              onChange={e => set('quantity_ordered', e.target.value)} required />
          </Field>
        </div>
        <div style={{ paddingLeft: 8 }}>
          <Field label="Unit Price (₹)">
            <input style={INPUT} type="number" min={0.01} step="0.01" value={form.unit_price}
              onChange={e => set('unit_price', e.target.value)} required />
          </Field>
        </div>
      </div>

      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 0 }}>
        <div style={{ paddingRight: 8 }}>
          <Field label="Order Status">
            <select style={SELECT} value={form.order_status}
              onChange={e => set('order_status', e.target.value)}>
              <option value="PENDING">PENDING</option>
              <option value="CONFIRMED">CONFIRMED</option>
            </select>
          </Field>
        </div>
        <div style={{ paddingLeft: 8 }}>
          <Field label="Source System">
            <select style={SELECT} value={form.source_system}
              onChange={e => set('source_system', e.target.value)}>
              <option value="DASHBOARD">DASHBOARD</option>
              <option value="WEB">WEB</option>
              <option value="MOBILE">MOBILE</option>
              <option value="B2B_PORTAL">B2B_PORTAL</option>
              <option value="EDI">EDI</option>
            </select>
          </Field>
        </div>
      </div>

      <PreviewBox label="Total Amount" value={`₹ ${(form.quantity_ordered * form.unit_price).toFixed(2)}`} />
      <PublishButton sending={sending} color="#38bdf8" topic="inventory-live-orders" />
    </form>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// ShipmentForm
// ─────────────────────────────────────────────────────────────────────────────
function ShipmentForm({ onSubmit, sending }) {
  const [form, setForm] = useState({
    shipment_id:        'SHP00001',
    product_id:         'PRD0001',
    store_id:           'STR001',
    shipment_status:    'IN_TRANSIT',
    quantity_in_transit: 50,
    current_location:   'Mumbai Depot',
    carrier:            'BlueDart',
    estimated_arrival:  '',
  });

  const set = (k, v) => setForm(f => ({ ...f, [k]: v }));

  const handleSubmit = (e) => {
    e.preventDefault();
    onSubmit({
      ...form,
      quantity_in_transit: parseInt(form.quantity_in_transit, 10),
      estimated_arrival: form.estimated_arrival || undefined,
    });
  };

  return (
    <form onSubmit={handleSubmit}>
      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 0 }}>
        <div style={{ paddingRight: 8 }}>
          <Field label="Shipment ID">
            <input style={INPUT} value={form.shipment_id}
              onChange={e => set('shipment_id', e.target.value)}
              placeholder="SHP00001" required />
          </Field>
        </div>
        <div style={{ paddingLeft: 8 }}>
          <Field label="Product ID">
            <input style={INPUT} value={form.product_id}
              onChange={e => set('product_id', e.target.value)}
              placeholder="PRD0001" required />
          </Field>
        </div>
      </div>

      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 0 }}>
        <div style={{ paddingRight: 8 }}>
          <Field label="Store ID">
            <input style={INPUT} value={form.store_id}
              onChange={e => set('store_id', e.target.value)}
              placeholder="STR001" required />
          </Field>
        </div>
        <div style={{ paddingLeft: 8 }}>
          <Field label="Shipment Status">
            <select style={SELECT} value={form.shipment_status}
              onChange={e => set('shipment_status', e.target.value)}>
              <option value="DISPATCHED">DISPATCHED</option>
              <option value="IN_TRANSIT">IN_TRANSIT</option>
              <option value="OUT_FOR_DELIVERY">OUT_FOR_DELIVERY</option>
              <option value="DELIVERED">DELIVERED</option>
              <option value="DELAYED">DELAYED ⚠</option>
            </select>
          </Field>
        </div>
      </div>

      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 0 }}>
        <div style={{ paddingRight: 8 }}>
          <Field label="Quantity in Transit">
            <input style={INPUT} type="number" min={1} value={form.quantity_in_transit}
              onChange={e => set('quantity_in_transit', e.target.value)} required />
          </Field>
        </div>
        <div style={{ paddingLeft: 8 }}>
          <Field label="Carrier">
            <select style={SELECT} value={form.carrier}
              onChange={e => set('carrier', e.target.value)}>
              {['BlueDart','DHL','FedEx','Delhivery','DTDC','Ecom Express'].map(c => (
                <option key={c} value={c}>{c}</option>
              ))}
            </select>
          </Field>
        </div>
      </div>

      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 0 }}>
        <div style={{ paddingRight: 8 }}>
          <Field label="Current Location">
            <input style={INPUT} value={form.current_location}
              onChange={e => set('current_location', e.target.value)}
              placeholder="e.g. Delhi Hub" />
          </Field>
        </div>
        <div style={{ paddingLeft: 8 }}>
          <Field label="Estimated Arrival">
            <input style={INPUT} type="date" value={form.estimated_arrival}
              onChange={e => set('estimated_arrival', e.target.value)} />
          </Field>
        </div>
      </div>

      {form.shipment_status === 'DELAYED' && (
        <div style={{
          background: 'rgba(245,158,11,0.1)', border: `1px solid ${C.warning}`,
          borderRadius: 6, padding: '8px 12px', marginBottom: 14,
          fontSize: 12, color: C.warning,
        }}>
          ⚠ DELAYED status will trigger a <strong>SHIPMENT_DELAY alert</strong> via Spark streaming.
        </div>
      )}

      <PublishButton sending={sending} color="#818cf8" topic="inventory-live-shipments" />
    </form>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// DispatchForm
// ─────────────────────────────────────────────────────────────────────────────
function DispatchForm({ onSubmit, sending }) {
  const [form, setForm] = useState({
    product_id:          'PRD0001',
    from_store_id:       'STR001',
    to_store_id:         'STR002',
    quantity_dispatched: 25,
    dispatch_reason:     'RESTOCK',
    dispatch_status:     'INITIATED',
    priority:            'NORMAL',
  });

  const set = (k, v) => setForm(f => ({ ...f, [k]: v }));

  const sameStore = form.from_store_id === form.to_store_id && form.from_store_id !== '';

  const handleSubmit = (e) => {
    e.preventDefault();
    if (sameStore) return;
    onSubmit({
      ...form,
      quantity_dispatched: parseInt(form.quantity_dispatched, 10),
    });
  };

  return (
    <form onSubmit={handleSubmit}>
      <Field label="Product ID">
        <input style={INPUT} value={form.product_id}
          onChange={e => set('product_id', e.target.value)}
          placeholder="PRD0001" required />
      </Field>

      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 0 }}>
        <div style={{ paddingRight: 8 }}>
          <Field label="From Store (Source)">
            <input style={{
              ...INPUT,
              borderColor: sameStore ? C.error : C.border,
            }} value={form.from_store_id}
              onChange={e => set('from_store_id', e.target.value)}
              placeholder="STR001" required />
          </Field>
        </div>
        <div style={{ paddingLeft: 8 }}>
          <Field label="To Store (Destination)">
            <input style={{
              ...INPUT,
              borderColor: sameStore ? C.error : C.border,
            }} value={form.to_store_id}
              onChange={e => set('to_store_id', e.target.value)}
              placeholder="STR002" required />
          </Field>
        </div>
      </div>

      {sameStore && (
        <div style={{
          background: 'rgba(239,68,68,0.1)', border: `1px solid ${C.error}`,
          borderRadius: 6, padding: '7px 12px', marginBottom: 12,
          fontSize: 12, color: C.error,
        }}>
          ✗ From store and To store cannot be the same.
        </div>
      )}

      <Field label="Quantity Dispatched">
        <input style={INPUT} type="number" min={1} value={form.quantity_dispatched}
          onChange={e => set('quantity_dispatched', e.target.value)} required />
      </Field>

      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 0 }}>
        <div style={{ paddingRight: 8 }}>
          <Field label="Dispatch Reason">
            <select style={SELECT} value={form.dispatch_reason}
              onChange={e => set('dispatch_reason', e.target.value)}>
              <option value="RESTOCK">RESTOCK</option>
              <option value="TRANSFER">TRANSFER</option>
              <option value="EMERGENCY_REPLENISH">EMERGENCY_REPLENISH 🚨</option>
              <option value="RETURN_TO_SUPPLIER">RETURN_TO_SUPPLIER</option>
            </select>
          </Field>
        </div>
        <div style={{ paddingLeft: 8 }}>
          <Field label="Priority">
            <select style={SELECT} value={form.priority}
              onChange={e => set('priority', e.target.value)}>
              <option value="NORMAL">NORMAL</option>
              <option value="HIGH">HIGH</option>
              <option value="URGENT">URGENT</option>
            </select>
          </Field>
        </div>
      </div>

      <Field label="Dispatch Status">
        <select style={SELECT} value={form.dispatch_status}
          onChange={e => set('dispatch_status', e.target.value)}>
          <option value="INITIATED">INITIATED</option>
          <option value="IN_TRANSIT">IN_TRANSIT</option>
          <option value="COMPLETED">COMPLETED</option>
          <option value="CANCELLED">CANCELLED</option>
        </select>
      </Field>

      {form.dispatch_reason === 'EMERGENCY_REPLENISH' && (
        <div style={{
          background: 'rgba(239,68,68,0.1)', border: `1px solid ${C.error}`,
          borderRadius: 6, padding: '8px 12px', marginBottom: 14,
          fontSize: 12, color: C.error,
        }}>
          🚨 EMERGENCY_REPLENISH will trigger a <strong>CRITICAL LOW_STOCK alert</strong> via Spark streaming.
        </div>
      )}

      <PublishButton sending={sending} color="#34d399" topic="inventory-live-dispatches" disabled={sameStore} />
    </form>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Shared sub-components
// ─────────────────────────────────────────────────────────────────────────────
function PreviewBox({ label, value }) {
  return (
    <div style={{
      background: C.bg, borderRadius: 6, padding: '8px 12px',
      marginBottom: 14, display: 'flex', justifyContent: 'space-between',
      border: `1px solid ${C.border}`,
    }}>
      <span style={{ fontSize: 12, color: C.muted }}>{label}</span>
      <span style={{ fontSize: 13, fontWeight: 700, color: C.text }}>{value}</span>
    </div>
  );
}

function PublishButton({ sending, color, topic, disabled = false }) {
  return (
    <div>
      <div style={{ fontSize: 11, color: C.muted, marginBottom: 8 }}>
        → Publishes to <code style={{ color }}>{topic}</code>
      </div>
      <button type="submit" disabled={sending || disabled} style={{
        width: '100%', padding: '10px 0',
        background: disabled ? C.border : sending ? `${color}60` : color,
        border: 'none', borderRadius: 7,
        color: disabled ? C.muted : '#0f172a',
        fontSize: 14, fontWeight: 700, cursor: disabled || sending ? 'not-allowed' : 'pointer',
        transition: 'all 0.15s',
        display: 'flex', alignItems: 'center', justifyContent: 'center', gap: 8,
      }}>
        {sending ? (
          <>
            <span style={{
              width: 14, height: 14, border: `2px solid #0f172a`,
              borderTopColor: 'transparent', borderRadius: '50%',
              animation: 'spin 0.6s linear infinite', display: 'inline-block',
            }} />
            Publishing…
          </>
        ) : (
          <>⚡ Publish to Kafka</>
        )}
      </button>
      <style>{`@keyframes spin { to { transform: rotate(360deg); } }`}</style>
    </div>
  );
}
