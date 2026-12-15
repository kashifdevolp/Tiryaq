import { Bar, BarChart, CartesianGrid, LabelList, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { day, num, short } from "./api";

const BLUE = "var(--series)", RED = "#dc3c3d", MUTED = "var(--muted)", GRID = "var(--line)";
export interface Point { date: string; amount: number; bad: boolean }

function Tip({ active, payload }: { active?: boolean; payload?: ReadonlyArray<{ payload: Point }> }) {
  if (!active || !payload?.length) return null;
  const p = payload[0].payload;
  return <div className="tip"><strong>Rs {num(Math.round(p.amount))}</strong><span>{day(p.date)}</span>{p.bad && <span>▲ Includes quarantined rows</span>}</div>;
}

const Mark = ({ cx, cy, payload }: { cx?: number; cy?: number; payload?: Point }) =>
  payload?.bad && cx !== undefined && cy !== undefined
    ? <path d={`M${cx},${cy - 8} L${cx + 7},${cy + 5} L${cx - 7},${cy + 5} Z`} fill={RED} stroke="var(--card)" strokeWidth={2} />
    : <g />;

export function SalesLine({ data }: { data: Point[] }) {
  return (
    <ResponsiveContainer width="100%" height={270}>
      <LineChart data={data} margin={{ top: 12, right: 12, left: 0, bottom: 0 }}>
        <CartesianGrid vertical={false} stroke={GRID} />
        <XAxis dataKey="date" tickFormatter={day} tick={{ fill: MUTED, fontSize: 12 }} tickLine={false} axisLine={{ stroke: GRID }} minTickGap={28} />
        <YAxis tickFormatter={short} tick={{ fill: MUTED, fontSize: 12 }} tickLine={false} axisLine={false} width={52} />
        <Tooltip content={<Tip />} cursor={{ stroke: "var(--muted)" }} />
        <Line dataKey="amount" stroke={BLUE} strokeWidth={2} dot={<Mark />} activeDot={{ r: 5, stroke: "var(--card)", strokeWidth: 2 }} animationDuration={900} />
      </LineChart>
    </ResponsiveContainer>
  );
}

export function Bars({ data }: { data: { name: string; amount: number }[] }) {
  return (
    <ResponsiveContainer width="100%" height={data.length * 36 + 8}>
      <BarChart data={data} layout="vertical" margin={{ top: 0, right: 56, left: 0, bottom: 0 }}>
        <XAxis type="number" hide domain={[0, "dataMax"]} />
        <YAxis type="category" dataKey="name" width={92} tick={{ fill: "var(--ink)", fontSize: 13 }} tickLine={false} axisLine={false} />
        <Tooltip formatter={(v) => [`Rs ${num(Math.round(Number(v)))}`, "Sales"]} cursor={{ fill: "var(--hover)" }} contentStyle={{ background: "var(--card)", border: "1px solid var(--line)", borderRadius: 8 }} labelStyle={{ color: "var(--muted)" }} itemStyle={{ color: "var(--ink)" }} />
        <Bar dataKey="amount" fill={BLUE} barSize={18} radius={[0, 4, 4, 0]} animationDuration={900}>
          <LabelList dataKey="amount" position="right" formatter={(v) => short(Number(v))} fill="var(--ink)" fontSize={12} />
        </Bar>
      </BarChart>
    </ResponsiveContainer>
  );
}
