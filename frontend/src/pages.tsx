import { useEffect, useMemo, useState, type FormEvent } from "react";
import { call, csv, day, isClosed, NAMES, num, rs, when, type Action, type Event, type Incident, type Me, type Preview, type Row, type Snapshot } from "./api";
import { Bars, SalesLine, type Point } from "./charts";
import type { LiveFeed } from "./live";
import { Badge, Card, Lineage, Stat, Steps, Table, title, type Column } from "./ui";

export interface PageProps {
  snap: Snapshot; me: Me; busy: Action | null;
  run: (action: Action, incident?: string, note?: string) => void;
  open: (id: string | null) => void; selected: string | null;
  feed: LiveFeed; go: (page: string, text?: string) => void; text: string;
}

const sum = <T,>(rows: T[], key: (r: T) => string, val: (r: T) => number) => {
  const m = new Map<string, number>();
  rows.forEach((r) => m.set(key(r), (m.get(key(r)) ?? 0) + val(r)));
  return [...m].map(([name, amount]) => ({ name, amount })).sort((a, b) => b.amount - a.amount);
};

const incidentCols: Column<Incident>[] = [
  { head: "Incident", cell: (r) => r.incident_id },
  { head: "Problem", cell: title },
  { head: "Day", cell: (r) => day(r.sale_date) },
  { head: "Detail", cell: (r) => r.detail },
  { head: "State", cell: (r) => <Badge state={r.state} /> },
];

export function SalesHistory({ snap }: PageProps) {
  const [city, setCity] = useState("");
  const [span, setSpan] = useState(0);
  const cities = useMemo(() => [...new Set(snap.daily.map((d) => d.city))].sort(), [snap]);
  const points = useMemo(() => {
    const m = new Map<string, Point>();
    for (const d of snap.daily) {
      if (city && d.city !== city) continue;
      const p = m.get(d.sale_date) ?? { date: d.sale_date, amount: 0, bad: false };
      p.amount += d.amount;
      p.bad ||= d.trust !== "OK";
      m.set(d.sale_date, p);
    }
    return [...m.values()].sort((a, b) => a.date.localeCompare(b.date));
  }, [snap, city]);
  const today = new Date().toISOString().slice(0, 10);
  const whole = points.filter((p) => p.date !== today), full = span ? whole.slice(-span) : whole;          // a half-finished day would look like a collapse
  const bad = full.filter((p) => p.bad).length;
  return (
    <>
      <Card title="Sales per day (Rs)" note={bad ? `▲ ${bad} ${bad === 1 ? "day includes" : "days include"} quarantined rows, so the total may be wrong` : "Every day is trusted"}
        action={<div className="row"><label className="field">Period<select value={span} onChange={(e) => setSpan(Number(e.target.value))}><option value={0}>All days</option><option value={7}>Last 7 days of data</option><option value={14}>Last 14 days of data</option></select></label><label className="field">City<select value={city} onChange={(e) => setCity(e.target.value)}><option value="">All</option>{cities.map((c) => <option key={c}>{c}</option>)}</select></label></div>}>
        <SalesLine data={full} />
      </Card>
      <div className="two">
        <Card title="Sales by city (Rs)"><Bars data={sum(snap.daily, (d) => d.city, (d) => d.amount)} /></Card>
        <Card title="Sales by category (Rs)"><Bars data={sum(snap.categories, (d) => d.category, (d) => d.amount)} /></Card>
      </div>
    </>
  );
}

export function Incidents(p: PageProps) {
  const { snap, me, busy, run, open, selected } = p;
  const inc = snap.incidents.find((i) => i.incident_id === selected);
  if (inc) return <Detail key={inc.incident_id} {...p} inc={inc} />;
  return (
    <Card title="All incidents" action={
      <div className="row">
        <button disabled={!me.can.includes("detect") || !!busy} onClick={() => run("detect")}>Detect problems</button>
        <button disabled={!me.can.includes("prove") || !!busy} onClick={() => run("prove")} title="Rebuild every table from raw data and compare">Prove repairs</button>
      </div>}>
      <Table rows={snap.incidents} cols={incidentCols} rowKey={(r) => r.incident_id} onPick={(r) => open(r.incident_id)} empty="No incidents yet" />
    </Card>
  );
}

const eventCols: Column<Event>[] = [
  { head: "Time", cell: (r) => when(r.at) }, { head: "Event", cell: (r) => r.event }, { head: "By", cell: (r) => r.actor },
  { head: "Plan", cell: (r) => <code>{r.plan_hash}</code> }, { head: "Note", cell: (r) => r.note },
];

function Detail({ snap, me, busy, run, open, inc }: PageProps & { inc: Incident }) {
  const [preview, setPreview] = useState<Preview | null>(null);
  const [tab, setTab] = useState("silver.sales");
  const events = snap.timeline.filter((e) => e.incident_id === inc.incident_id);
  const closed = isClosed(inc.state);
  useEffect(() => {
    let live = true;
    call<Preview | null>(`/incidents/${inc.incident_id}/preview`).then((r) => live && setPreview(r)).catch(() => {});
    return () => { live = false; };
  }, [inc.incident_id, snap.updated_at]);
  const preparer = events.find((e) => e.event === "PREVIEWED")?.actor;
  const own = inc.state === "PREVIEWED" && preparer === me.name;
  const [reason, setReason] = useState<string | null>(null);
  const hint = inc.state === "DISMISSED" ? `Dismissed: ${events.find((e) => e.event === "DISMISSED")?.note}` : closed ? "This incident is closed."
    : inc.state === "OPEN" ? "Next: an engineer prepares the fix."
    : inc.state === "PREVIEWED" ? (own ? "You prepared this fix, so someone else must approve it." : `Next: an approver reviews the fix prepared by ${preparer}.`)
    : "Next: an engineer applies the approved fix.";
  return (
    <>
      <button className="link back" onClick={() => open(null)}>← All incidents</button>
      <Card title={title(inc)} note={`${inc.incident_id}, ${day(inc.sale_date)}, ${inc.detail}`} action={<Badge state={inc.state} />}>
        {inc.state !== "DISMISSED" && <Steps state={inc.state} />}
        <div className="actions">
          <span>{hint}</span>
          {!closed && <div className="row">
            <button disabled={!me.can.includes("preview") || !!busy} onClick={() => run("preview", inc.incident_id)}>Prepare fix</button>
            <button disabled={!me.can.includes("approve") || inc.state !== "PREVIEWED" || own || !!busy} onClick={() => run("approve", inc.incident_id)}>Approve</button>
            <button className="primary" disabled={!me.can.includes("heal") || inc.state !== "APPROVED" || !!busy} onClick={() => run("heal", inc.incident_id)}>Heal</button>
            {me.can.includes("dismiss") && <button disabled={!!busy} aria-expanded={reason !== null} onClick={() => setReason(reason === null ? "" : null)}>Dismiss</button>}
          </div>}
        </div>
        {!closed && reason !== null && (
          <form className="row" onSubmit={(e) => { e.preventDefault(); run("dismiss", inc.incident_id, reason); setReason(null); }}>
            <label className="field">Why is this data right?<input autoFocus required maxLength={500} size={48} value={reason} onChange={(e) => setReason(e.target.value)} /></label>
            <button disabled={!reason.trim()}>Close without changing data</button>
          </form>
        )}
      </Card>
      <Card title={closed ? "Rows that were affected" : "Affected rows"} note={closed ? undefined : "Outlined tables hold quarantined rows. Everything else stays in use."}>
        <Lineage edges={snap.edges} trace={snap.traces[inc.incident_id] ?? {}} closed={closed} />
      </Card>
      {preview && (
        <Card title="What the fix changes" note={`Plan ${preview.plan}, prepared by ${preview.by}`}>
          <div className="tabs" role="tablist">
            {Object.entries(preview.tables).map(([t, c]) => <button key={t} role="tab" aria-selected={t === tab} onClick={() => setTab(t)}>{NAMES[t]} ({num(c.count)})</button>)}
          </div>
          <Table rows={preview.tables[tab].rows} rowKey={(r) => r.k} cols={[
            { head: "Row", cell: (r) => r.k },
            { head: "Amount now (Rs)", right: true, cell: (r) => rs(r.old) },
            { head: "After the fix (Rs)", right: true, cell: (r) => (r.new === null ? "Removed" : rs(r.new)) },
          ]} />
          {preview.tables[tab].count > 50 && <p className="empty">First 50 rows</p>}
        </Card>
      )}
      <Card title="History"><Table rows={events} cols={eventCols} rowKey={(e, i) => e.at + i} /></Card>
    </>
  );
}

const TABLES = ["silver.sales", "gold.daily_store", "gold.daily_city", "gold.monthly_category"];

export function Data({ snap, text }: PageProps) {
  const [q, setQ] = useState({ table: /^\d{8}/.test(text) ? "silver.sales" : "gold.daily_city", trust: "", text });
  const [rows, setRows] = useState<Row[] | null>(null);
  const [error, setError] = useState("");
  useEffect(() => {
    let live = true;
    setRows(null);
    const t = setTimeout(() => {
      const p = new URLSearchParams({ table: q.table, text: q.text, ...(q.trust ? { trust: q.trust } : {}) });
      call<Row[]>(`/explore?${p}`).then((r) => { if (live) { setRows(r); setError(""); } }).catch((e) => live && setError(e.message));
    }, 350);
    return () => { live = false; clearTimeout(t); };
  }, [q, snap.incidents]);
  const cols: Column<Row>[] = rows?.length ? Object.keys(rows[0]).filter((c) => c !== "k").map((c) => {
    const money = c === "amount" || c === "unit_price";
    return {
      head: money ? `${c} (Rs)` : c, right: money || c === "qty" || c === "sales",
      cell: (r) => money ? rs(Number(r[c]) / 100) : c === "trust" ? (r[c] === "OK" ? "OK" : <span className="badge critical"><i aria-hidden>▲</i>Quarantined</span>) : String(r[c] ?? ""),
    };
  }) : [];
  return (
    <Card title={NAMES[q.table]} note={rows ? `${num(rows.length)} rows${rows.length === 500 ? " (limit reached, narrow the search)" : ""}` : "Loading"}
      action={<div className="row">
        <label className="field">Table<select value={q.table} onChange={(e) => setQ({ ...q, table: e.target.value })}>{TABLES.map((t) => <option key={t} value={t}>{NAMES[t]}</option>)}</select></label>
        <label className="field">Trust<select value={q.trust} onChange={(e) => setQ({ ...q, trust: e.target.value })}><option value="">All</option><option value="OK">OK</option><option value="QUARANTINED">Quarantined</option></select></label>
        <label className="field">Search<input value={q.text} placeholder="2026-03-25 or Lahore" onChange={(e) => setQ({ ...q, text: e.target.value })} /></label>
        <button disabled={!rows?.length} onClick={() => rows && csv(`${q.table}.csv`, rows)}>Download CSV</button>
      </div>}>
      {error ? <p className="error">{error}</p> : rows ? <Table rows={rows} cols={cols} rowKey={(r) => String(r.k)} /> : <div className="skeleton" />}
    </Card>
  );
}

export function Audit({ snap, open }: PageProps) {
  const [who, setWho] = useState("");
  const rows = snap.timeline.filter((e) => !who || e.actor === who);
  return (
    <Card title="Audit log" note="Every step on every incident. The application only adds to this log."
      action={<div className="row">
        <label className="field">By<select value={who} onChange={(e) => setWho(e.target.value)}><option value="">Everyone</option>{[...new Set(snap.timeline.map((e) => e.actor))].sort().map((a) => <option key={a}>{a}</option>)}</select></label>
        <button onClick={() => csv("audit.csv", rows as unknown as Row[])}>Download CSV</button>
      </div>}>
      <Table rows={rows} rowKey={(e, i) => e.at + i} onPick={(e) => open(e.incident_id)} cols={[{ head: "Incident", cell: (r) => r.incident_id }, ...eventCols]} />
    </Card>
  );
}

export function Health({ snap }: PageProps) {
  const stuck = snap.runs.filter((r) => !r.finished).length;
  return (
    <>
      <div className="stats">
        <Stat label="Writer" value={snap.lease.busy ? "Busy" : "Idle"} note={`Epoch ${snap.lease.epoch}`} />
        <Stat label="Unfinished runs" value={String(stuck)} tone={stuck && !snap.lease.busy ? "critical" : ""} note={stuck ? "Completed by the next load or heal" : "Nothing to recover"} />
        <Stat label="Raw events" value={num(snap.tables[0].rows)} note={`${num(snap.tables[0].files)} files`} />
        <Stat label="Storage" value={`${snap.tables.reduce((a, t) => a + t.size_mb, 0).toFixed(1)} MB`} note="Current table versions" />
      </div>
      <Card title="Tables"><Table rows={snap.tables} rowKey={(t) => t.table} cols={[
        { head: "Table", cell: (t) => NAMES[t.table] }, { head: "Rows", right: true, cell: (t) => num(t.rows) }, { head: "Files", right: true, cell: (t) => num(t.files) },
        { head: "Size (MB)", right: true, cell: (t) => t.size_mb.toFixed(2) }, { head: "Last change", cell: (t) => when(t.last_change) }]} /></Card>
      <Card title="Runs"><Table rows={snap.runs} rowKey={(r) => r.run_id} cols={[
        { head: "Run", cell: (r) => r.run_id }, { head: "Kind", cell: (r) => r.kind }, { head: "Started", cell: (r) => when(r.started) },
        { head: "Status", cell: (r) => (r.finished ? "Finished" : "Unfinished") }, { head: "Seconds", right: true, cell: (r) => r.seconds }, { head: "Incident", cell: (r) => r.incident_id }]} /></Card>
    </>
  );
}

export function Users({ me }: PageProps) {
  const [rows, setRows] = useState<{ name: string; role: string }[]>([]);
  const [msg, setMsg] = useState<[string, string] | null>(null);
  const load = () => call<typeof rows>("/users").then(setRows).catch((e) => setMsg(["error", e.message]));
  useEffect(() => { load(); }, []);
  async function save(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    const form = e.currentTarget, f = new FormData(form), name = String(f.get("name"));
    try {
      await call("/users", "PUT", { name, role: f.get("role"), password: f.get("password") });
      form.reset();
      setMsg(["ok", name === me.name ? "Saved. Sign in again with the new password." : `Saved ${name}`]);
      load();
    } catch (err) { setMsg(["error", (err as Error).message]); }
  }
  return (
    <div className="two">
      <Card title="People"><Table rows={rows} rowKey={(r) => r.name} cols={[{ head: "Name", cell: (r) => r.name }, { head: "Role", cell: (r) => r.role }]} /></Card>
      <Card title="Add a person or reset a password">
        <form className="stack" onSubmit={save}>
          <label className="field">Name<input name="name" required autoComplete="off" /></label>
          <label className="field">Role<select name="role">{["viewer", "engineer", "approver", "admin"].map((r) => <option key={r}>{r}</option>)}</select></label>
          <label className="field">Password (at least {me.min_password} characters)<input name="password" type="password" minLength={me.min_password} required autoComplete="new-password" /></label>
          <button className="primary">Save</button>
          {msg && <p className={msg[0]} role="status">{msg[1]}</p>}
        </form>
      </Card>
    </div>
  );
}

