import { useEffect, useRef, useState, type ReactNode } from "react";
import { call, isClosed, num, rs, short, type Live, type Sale } from "./api";
import type { PageProps } from "./pages";
import { Badge, calm, Count } from "./ui";

const WINDOW = 60;                                    // seconds on the live chart
interface Pulse { second: number; amount: number }

/** Rupees per second, scrolling. Drawn on canvas because it moves every frame. */
function Ticker({ pulses }: { pulses: Pulse[] }) {
  const box = useRef<HTMLCanvasElement>(null);
  const data = useRef(pulses);
  data.current = pulses;
  useEffect(() => {
    const cv = box.current!, g = cv.getContext("2d")!;
    let frame = 0, top = 1, last = 0;
    const draw = (t: number) => {
      frame = requestAnimationFrame(draw);
      if (calm() && t - last < 1000) return;
      last = t;
      const css = getComputedStyle(cv), ratio = devicePixelRatio, W = cv.clientWidth, H = cv.clientHeight;
      if (cv.width !== W * ratio || cv.height !== H * ratio) { cv.width = W * ratio; cv.height = H * ratio; }
      g.setTransform(ratio, 0, 0, ratio, 0, 0);
      g.clearRect(0, 0, W, H);
      const now = Date.now() / 1000 - 2.5;             // a short delay, so a point is complete before it appears
      const at = new Map(data.current.map((p) => [p.second, p.amount]));
      const pts: [number, number][] = [];
      for (let s = Math.floor(now) - WINDOW - 1; s <= Math.ceil(now); s++) pts.push([s, at.get(s) ?? 0]);
      const want = Math.max(1, ...pts.map((p) => p[1])) * 1.15;
      top += (want - top) * (calm() ? 1 : 0.06);
      const left = 52, floor = H - 22;
      const x = (s: number) => left + ((s - now + WINDOW) / WINDOW) * (W - left), y = (v: number) => floor - (v / top) * (floor - 8);
      g.font = "12px system-ui"; g.fillStyle = css.getPropertyValue("--muted"); g.strokeStyle = css.getPropertyValue("--line"); g.lineWidth = 1;
      for (let i = 0; i <= 3; i++) {
        const v = (top / 3) * i;
        g.beginPath(); g.moveTo(left, y(v)); g.lineTo(W, y(v)); g.stroke(); g.textAlign = "right"; g.fillText(short(v), left - 8, y(v) + 4);
      }
      g.textAlign = "left"; g.fillText("60 s ago", left, H - 4); g.textAlign = "right"; g.fillText("Now", W - 2, H - 4);
      g.save(); g.beginPath(); g.rect(left, 0, W - left, H); g.clip();
      const line = new Path2D();
      pts.forEach(([s, v], i) => {
        if (!i) return line.moveTo(x(s), y(v));
        const [ps, pv] = pts[i - 1], mid = (x(ps) + x(s)) / 2;
        line.bezierCurveTo(mid, y(pv), mid, y(v), x(s), y(v));
      });
      const color = css.getPropertyValue("--series").trim(), area = new Path2D(line);
      area.lineTo(x(pts[pts.length - 1][0]), floor); area.lineTo(x(pts[0][0]), floor);
      g.globalAlpha = 0.07; g.fillStyle = color; g.fill(area); g.globalAlpha = 1; g.strokeStyle = color; g.lineWidth = 1.5; g.stroke(line);
      g.restore();
    };
    frame = requestAnimationFrame(draw);
    return () => cancelAnimationFrame(frame);
  }, []);
  return <canvas ref={box} className="ticker" role="img" aria-label="Sales value per second over the last minute" />;
}

/** Recent cycles as a thin line. Every point is a real measurement. */
function Spark({ data }: { data: number[] }) {
  if (data.length < 2) return <svg className="spark" aria-hidden />;
  const lo = Math.min(...data), range = Math.max(...data) - lo;
  const pts = data.map((v, i) => [(i / (data.length - 1)) * 120, range ? 40 - ((v - lo) / range) * 34 : 24]);
  const line = `M${pts.map(([x, y]) => `${x.toFixed(1)},${y.toFixed(1)}`).join(" L")}`;
  return (
    <svg className="spark" viewBox="0 0 120 44" preserveAspectRatio="none" aria-hidden>
      <path className="stroke" d={line} pathLength={1} fill="none" stroke="var(--muted)" strokeWidth={1.5} vectorEffect="non-scaling-stroke" />
    </svg>
  );
}

function Kpi({ label, value, note, warn, data }: { label: string; value: ReactNode; note: string; warn?: boolean; data: number[] }) {
  return (
    <div className="kpi">
      <span>{label}</span>
      <div><strong>{value}</strong><Spark data={data} /></div>
      <small className={warn ? "warn" : ""}>{note}</small>
    </div>
  );
}

const STAGES: [string, string, Live["stage"][]][] = [
  ["Shops", "", []], ["Landing", "Files", ["landing"]], ["Raw events", "Bronze", ["bronze"]],
  ["Tables", "Silver and Gold", ["tables"]], ["Checks", "", ["checking", "tidying"]],
];

/** The pipeline as it is right now. The running stage comes from the server, and only the link into it moves. */
function Pipeline({ live, open }: { live: Live; open: number }) {
  const at = STAGES.findIndex(([, , on]) => on.includes(live.stage));
  return (
    <ol className="pipe">
      {STAGES.map(([name, sub], i) => {
        const last = i === STAGES.length - 1;
        return (
          <li key={name} className={i === at ? "on" : ""}>
            {i > 0 && <div className="wire" aria-hidden>{i === at && <i />}</div>}
            <div className="stage">
              <strong>{name}{i === at && <small>Running</small>}</strong>
              <span className={last && open ? "warn" : ""}>{i === 0 ? `${num(live.waiting)} waiting` : last ? (open ? `${open} open` : "All clear") : sub}</span>
            </div>
          </li>
        );
      })}
    </ol>
  );
}

export interface LiveFeed { live: Live | null | undefined; sales: Sale[]; pulses: Pulse[]; online: boolean }

/** Polls once a second for as long as someone is signed in, so the chart survives a change of page. */
export function useLive(on: boolean): LiveFeed {
  const [state, setState] = useState<LiveFeed>({ live: undefined, sales: [], pulses: [], online: true });
  useEffect(() => {
    if (!on) return;
    let alive = true, timer = 0, seen = 0;
    const poll = async () => {
      try {
        const now = await call<Live | null>(`/live?after=${seen}`);
        if (!alive) return;
        if (now && now.seq < seen) { seen = 0; setState({ live: now, sales: [], pulses: [], online: true }); }   // the server restarted
        else {
          seen = now?.seq ?? 0;
          setState((old) => {
            if (!now) return { ...old, live: now, online: true };
            const m = new Map(old.pulses.map((p) => [p.second, p.amount]));
            for (const e of now.events) { const s = Math.floor(Date.parse(e.at) / 1000); m.set(s, (m.get(s) ?? 0) + e.amount); }
            return {
              live: now, online: true, sales: [...now.events].reverse().concat(old.sales).slice(0, 40),
              pulses: [...m].map(([second, amount]) => ({ second, amount })).filter((p) => p.second > Date.now() / 1000 - WINDOW - 6),
            };
          });
        }
      } catch { if (alive) setState((old) => ({ ...old, online: false })); }
      if (alive) timer = window.setTimeout(poll, 1000);
    };
    poll();
    return () => { alive = false; clearTimeout(timer); };
  }, [on]);
  return state;
}

const signed = (n: number, digits = 0) => `${n < 0 ? "−" : "+"}${Math.abs(n).toLocaleString("en-US", { maximumFractionDigits: digits })}`;

export function Dashboard({ snap, me, open, go, feed }: PageProps) {
  const { live, sales, pulses } = feed;
  const [note, setNote] = useState("");
  if (live === undefined) return <section className="card"><div className="skeleton" /></section>;
  if (!live) return <section className="card"><h2>The live feed is off</h2><p>Start the server with <code>tiryaq --data data/live serve --live</code></p></section>;
  const today = new Date().toISOString().slice(0, 10);
  const rows = snap.daily.filter((d) => d.sale_date === today);
  const active = snap.incidents.filter((i) => !isClosed(i.state));
  const cities = rows.map((r) => ({ name: r.city, amount: r.amount, bad: r.trust !== "OK" })).sort((a, b) => b.amount - a.amount);
  const max = Math.max(1, ...cities.map((c) => c.amount));
  const h = live.history, now = h[h.length - 1], before = h[h.length - 2];
  const series = (k: keyof Live["history"][number]) => h.map((p) => p[k]);
  const wait = "Waiting for the first cycle";
  const faster = now && before ? ((now.cycle_s - before.cycle_s) / before.cycle_s) * 100 : 0;
  async function sendBad() {
    try { await call("/live/bad-batch", "POST"); setNote("12 sales with wrong prices are on their way. Watch the Checks stage."); }
    catch (e) { setNote((e as Error).message); }
  }
  return (
    <>
      <div className="kpis">
        <Kpi label="Sales today" value={<Count to={rows.reduce((a, r) => a + r.sales, 0)} />} data={series("sales")}
          note={now && before ? `${signed(now.sales - before.sales)} in last cycle` : wait} />
        <Kpi label="Raw rows stored" value={<Count to={snap.tables[0].rows} />} data={series("rows")}
          note={now && before ? `${signed(now.rows - before.rows)} in last cycle` : wait} />
        <Kpi label="Stores selling today" value={<Count to={now?.stores ?? 0} />} data={series("stores")} note={`of ${live.store_count} stores`} />
        <Kpi label="Pipeline cycle time" value={live.last_cycle_s === null ? "Starting" : <Count to={live.last_cycle_s} digits={1} unit=" s" />} data={series("cycle_s")}
          note={now && before ? `${signed(faster, 1)}% vs last` : wait} />
        <Kpi label="Trusted rows" value={now ? <Count to={Math.floor(now.trusted * 100) / 100} digits={2} unit="%" /> : "Starting"} data={series("trusted")}
          note={now ? `${num(now.quarantined)} quarantined` : wait} warn={!!now?.quarantined} />
      </div>
      <section className="card">
        <header>
          <div><h2>Pipeline</h2><p>{live.error ?? "Simulated shops, real processing"}</p></div>
          {me.can.includes("detect") && <button onClick={sendBad}>Send bad data</button>}
        </header>
        <Pipeline live={live} open={active.length} />
        {note && <p className="empty" role="status">{note}</p>}
      </section>
      <div className="live">
        <section className="card">
          <header><h2>Sales arriving (Rs per second)</h2></header>
          <Ticker pulses={pulses} />
        </section>
        <section className="card">
          <header><h2>Latest sales</h2><button className="link" onClick={() => go("Data", today.replaceAll("-", ""))}>View all</button></header>
          <ul className="feed">
            {sales.map((s) => {
              const done = s.seq <= live.processed_seq;
              return (
                <li key={s.seq}>
                  <span className={done ? "done" : "wait"}>{done ? "In tables" : "Arriving"}</span>
                  <span>{s.city}, store {s.store}</span><span className="cat">{s.category}</span><b>{rs(s.amount)}</b>
                </li>
              );
            })}
          </ul>
        </section>
      </div>
      <div className="two">
        <section className="card">
          <header><h2>Today by city (Rs)</h2><button className="link" onClick={() => go("Sales history")}>View all</button></header>
          {cities.length ? <ul className="race">{cities.map((c) => (
            <li key={c.name}><span>{c.name}</span><div><i style={{ width: `${(c.amount / max) * 100}%` }} /></div><b>{c.bad && <em title="Includes quarantined rows">▲ </em>}{short(c.amount)}</b></li>
          ))}</ul> : <p className="empty">The first cycle is still running</p>}
        </section>
        <section className="card">
          <header><h2>Needs attention</h2><button className="link" onClick={() => open(null)}>View all</button></header>
          {active.length ? <ul className="alerts">{[...active].reverse().slice(0, 6).map((i) => (
            <li key={i.incident_id}><button className="link" onClick={() => open(i.incident_id)}>{i.incident_id}</button><span>Store {i.store_id}, {i.detail}</span><Badge state={i.state} /></li>
          ))}</ul> : <p className="empty">No open incidents</p>}
        </section>
      </div>
    </>
  );
}

/** Sign-in backdrop: data flows through a network, some of it goes bad, and it is healed on the way. */
export function Flow() {
  const box = useRef<HTMLCanvasElement>(null);
  useEffect(() => {
    const cv = box.current!, g = cv.getContext("2d")!;
    const lanes = Array.from({ length: 11 }, (_, i) => ({ y: (i + 0.5) / 11, bend: Math.sin(i * 2.4) * 0.09 }));
    const dots = Array.from({ length: 46 }, () => ({ lane: Math.floor(Math.random() * 11), p: Math.random(), v: 0.0003 + Math.random() * 0.0006, bad: Math.random() < 0.1 }));
    let frame = 0;
    const draw = () => {
      const W = cv.clientWidth, H = cv.clientHeight, ratio = devicePixelRatio;
      if (cv.width !== W * ratio || cv.height !== H * ratio) { cv.width = W * ratio; cv.height = H * ratio; }
      g.setTransform(ratio, 0, 0, ratio, 0, 0);
      g.clearRect(0, 0, W, H);
      const at = (lane: number, p: number) => (lanes[lane].y + lanes[lane].bend * Math.sin(p * Math.PI * 2)) * H;
      g.strokeStyle = "rgba(128,128,128,0.14)"; g.lineWidth = 1;
      lanes.forEach((_, l) => { g.beginPath(); for (let i = 0; i <= 60; i++) g.lineTo((i / 60) * W, at(l, i / 60)); g.stroke(); });
      for (const d of dots) {
        d.p += d.v;
        if (d.p > 1) { d.p = 0; d.lane = Math.floor(Math.random() * 11); d.bad = Math.random() < 0.1; }
        g.fillStyle = !d.bad || d.p < 0.18 ? "#8a8a8a" : d.p < 0.62 ? "#eb6263" : "#0aac23";
        g.globalAlpha = Math.min(1, d.p * 8, (1 - d.p) * 8);
        g.beginPath(); g.arc(d.p * W, at(d.lane, d.p), d.bad ? 2.6 : 1.8, 0, 7); g.fill();
      }
      g.globalAlpha = 1;
      if (!calm()) frame = requestAnimationFrame(draw);
    };
    draw();
    return () => cancelAnimationFrame(frame);
  }, []);
  return <canvas ref={box} className="flow" aria-hidden />;
}
