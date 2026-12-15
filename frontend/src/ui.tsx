import { useEffect, useRef, useState, type ReactNode } from "react";
import { KINDS, NAMES, num, type Incident, type State } from "./api";

const STATE: Record<State, [string, string, string]> = {
  OPEN: ["critical", "▲", "Open"],
  PREVIEWED: ["warning", "●", "Awaiting approval"],
  APPROVED: ["warning", "●", "Approved"],
  HEALED: ["good", "✓", "Healed"],
  PROVEN: ["good", "✓", "Proven"],
  DISMISSED: ["neutral", "–", "Dismissed"],
};

export function Badge({ state }: { state: State }) {
  const [tone, icon, label] = STATE[state];
  return <span className={`badge ${tone}`}><i aria-hidden>{icon}</i>{label}</span>;
}

export function Card({ title, note, action, children }: { title?: string; note?: string; action?: ReactNode; children: ReactNode }) {
  return (
    <section className="card">
      {(title || action) && <header><div><h2>{title}</h2>{note && <p>{note}</p>}</div>{action}</header>}
      {children}
    </section>
  );
}

export const calm = () => matchMedia("(prefers-reduced-motion: reduce)").matches;

/** A number that rolls to its new value. */
export function Count({ to, digits = 0, unit = "" }: { to: number; digits?: number; unit?: string }) {
  const [shown, setShown] = useState(calm() ? to : 0);
  const now = useRef(shown);
  useEffect(() => {
    if (calm()) { setShown(to); return; }
    const from = now.current, start = performance.now();
    let frame = requestAnimationFrame(function step(t) {
      const p = Math.min(1, Math.max(0, (t - start) / 900));
      now.current = from + (to - from) * (1 - (1 - p) ** 3);
      setShown(now.current);
      if (p < 1) frame = requestAnimationFrame(step);
    });
    return () => cancelAnimationFrame(frame);
  }, [to]);
  return <>{shown.toLocaleString("en-US", { minimumFractionDigits: digits, maximumFractionDigits: digits })}{unit}</>;
}

export function Stat({ label, value, tone, note }: { label: string; value: ReactNode; tone?: string; note?: string }) {
  return <div className={`stat ${tone ?? ""}`}><span>{label}</span><strong>{value}</strong>{note && <small>{note}</small>}</div>;
}

export interface Column<T> { head: string; cell: (r: T) => ReactNode; right?: boolean }

export function Table<T>({ rows, cols, rowKey, onPick, empty = "Nothing to show" }: {
  rows: T[]; cols: Column<T>[]; rowKey: (r: T, i: number) => string; onPick?: (r: T) => void; empty?: string;
}) {
  if (!rows.length) return <p className="empty">{empty}</p>;
  return (
    <div className="scroll">
      <table>
        <thead><tr>{cols.map((c) => <th key={c.head} className={c.right ? "r" : ""}>{c.head}</th>)}</tr></thead>
        <tbody>
          {rows.map((r, i) => (
            <tr key={rowKey(r, i)} className={onPick ? "pick" : ""} onClick={() => onPick?.(r)}>
              {cols.map((c, j) => (
                <td key={c.head} className={c.right ? "r" : ""}>
                  {onPick && j === 0 ? <button className="link">{c.cell(r)}</button> : c.cell(r)}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

const STEPS: [State, string][] = [["OPEN", "Detected"], ["PREVIEWED", "Fix prepared"], ["APPROVED", "Approved"], ["HEALED", "Healed"], ["PROVEN", "Proven"]];

export function Steps({ state }: { state: State }) {
  const at = STEPS.findIndex(([s]) => s === state);
  return (
    <ol className="steps">
      {STEPS.map(([s, label], i) => (
        <li key={s} className={i <= at ? "on" : ""} aria-current={i === at ? "step" : undefined}><b>{i <= at ? "✓" : i + 1}</b>{label}</li>
      ))}
    </ol>
  );
}

/** Tables in columns by distance from the source, with the affected ones outlined. */
export function Lineage({ edges, trace, closed }: { edges: [string, string][]; trace: Record<string, [number, number]>; closed: boolean }) {
  const depth: Record<string, number> = { [edges[0][0]]: 0 };
  for (const [from, to] of edges) depth[to] = depth[from] + 1;
  const columns: string[][] = [];
  for (const [t, d] of Object.entries(depth)) (columns[d] ??= []).push(t);
  const W = 190, H = 62, GX = 64, GY = 22;
  const tall = Math.max(...columns.map((c) => c.length));
  const height = tall * (H + GY) - GY + 4;
  const pos: Record<string, [number, number]> = {};
  columns.forEach((c, x) => c.forEach((t, y) => {
    pos[t] = [2 + x * (W + GX), 2 + (height - 4 - (c.length * (H + GY) - GY)) / 2 + y * (H + GY)];
  }));
  return (
    <div className="scroll">
      <svg width={columns.length * (W + GX) - GX + 4} height={height} role="img" aria-label="How the bad rows spread between tables">
        {edges.map(([a, b]) => {
          const [x1, y1] = [pos[a][0] + W, pos[a][1] + H / 2], [x2, y2] = [pos[b][0], pos[b][1] + H / 2];
          const d = `M${x1},${y1} C${x1 + GX / 2},${y1} ${x2 - GX / 2},${y2} ${x2},${y2}`;
          const bad = !closed && (trace[b]?.[0] ?? 0) > 0;
          return (
            <g key={a + b}>
              <path className="edge" d={d} />
              {!calm() && [0, 1.05].map((begin) => (
                <circle key={begin} r={2} className={bad ? "dot bad" : "dot"}><animateMotion dur="2.1s" begin={`${begin}s`} repeatCount="indefinite" path={d} /></circle>
              ))}
            </g>
          );
        })}
        {Object.entries(pos).map(([t, [x, y]]) => {
          const [hit, total] = trace[t] ?? [0, 0];
          return (
            <g key={t} transform={`translate(${x},${y})`} className={`node ${hit ? (closed ? "fixed" : "hit") : ""}`}>
              <rect width={W} height={H} rx={8} />
              <text x={14} y={26} className="name">{NAMES[t]}</text>
              <text x={14} y={46}>{t in trace ? `${num(hit)} of ${num(total)} rows` : "Source data"}</text>
            </g>
          );
        })}
      </svg>
    </div>
  );
}

export const title = (i: Incident) => `${KINDS[i.kind]}, store ${i.store_id}`;
