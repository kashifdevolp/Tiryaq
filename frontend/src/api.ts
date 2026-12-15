export type Action = "detect" | "preview" | "approve" | "dismiss" | "heal" | "prove";
export type State = "OPEN" | "PREVIEWED" | "APPROVED" | "HEALED" | "PROVEN" | "DISMISSED";
export type Trust = "OK" | "QUARANTINED";

export interface Me { name: string; role: string; can: string[]; min_password: number }
export interface Incident {
  incident_id: string; kind: "BAD_VALUE" | "DUPLICATE" | "MISSING"; store_id: number;
  sale_date: string; detail: string; state: State; opened_at: string;
}
export interface Daily { sale_date: string; city: string; sales: number; amount: number; trust: Trust }
export interface Category { month: string; category: string; amount: number; trust: Trust }
export interface Event { incident_id: string; event: string; actor: string; plan_hash: string | null; note: string | null; at: string }
export interface Run {
  run_id: string; kind: string; started: string; finished: string | null; seconds: number | null;
  epoch: number; incident_id: string | null;
}
export interface TableInfo { table: string; rows: number; files: number; size_mb: number; last_change: string }
export interface Snapshot {
  incidents: Incident[]; traces: Record<string, Record<string, [number, number]>>; edges: [string, string][];
  timeline: Event[]; daily: Daily[]; categories: Category[]; trust: Record<string, [number, number]>;
  runs: Run[]; tables: TableInfo[]; lease: { epoch: number; busy: boolean };
  stats: { healed: number; median_s: number | null; last_proof: string | null }; updated_at: string;
}
export interface Change { k: string; old: number | null; new: number | null }
export interface Preview { plan: string; by: string; tables: Record<string, { count: number; rows: Change[] }> }
export interface Job {
  id: string; action: Action; incident: string | null; user: string;
  state: "queued" | "running" | "done" | "refused" | "failed"; message: string | null;
}
export interface Sale { seq: number; at: string; sale_id: string; store: number; city: string; category: string; amount: number }
export interface Live {
  events: Sale[]; seq: number; processed_seq: number; arrived: number; waiting: number; cycles: number; store_count: number;
  history: { sales: number; rows: number; stores: number; cycle_s: number; quarantined: number; trusted: number }[];
  stage: "idle" | "landing" | "bronze" | "tables" | "checking" | "tidying"; last_cycle_s: number | null; error: string | null;
}
export type Row = Record<string, string | number | null | string[]>;

export class ApiError extends Error {
  constructor(public status: number, message: string) { super(message); }
}

export async function call<T>(path: string, method = "GET", body?: unknown): Promise<T> {
  let r: Response;
  try {
    r = await fetch(`/api${path}`, {
      method,
      headers: { "x-tiryaq": "1", ...(body ? { "content-type": "application/json" } : {}) },
      body: body ? JSON.stringify(body) : undefined,
    });
  } catch {
    throw new ApiError(0, "Cannot reach the server");
  }
  const data = await r.json().catch(() => null);
  if (!r.ok) throw new ApiError(r.status, typeof data?.detail === "string" ? data.detail : `Request failed (${r.status})`);
  return data as T;
}

export const NAMES: Record<string, string> = {
  "bronze.sales_raw": "Raw events", "silver.sales": "Clean sales", "gold.daily_store": "Daily by store",
  "gold.daily_city": "Daily by city", "gold.monthly_category": "Monthly by category",
};
export const KINDS = { BAD_VALUE: "Wrong values", DUPLICATE: "Duplicate sales", MISSING: "Missing sales" };
export const isClosed = (s: State) => s === "HEALED" || s === "PROVEN" || s === "DISMISSED";

export const num = (n: number) => n.toLocaleString("en-US");
export const rs = (n: number | null) => (n === null ? "None" : n.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 }));
export const short = (n: number) => Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 }).format(n);
// Spark timestamps arrive in UTC without a zone.
const utc = (s: string) => new Date(/Z|[+-]\d\d:\d\d$/.test(s) ? s : `${s}Z`);
export const when = (s: string | null) =>
  s ? utc(s).toLocaleString("en-GB", { day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit", second: "2-digit" }) : "None";
export const day = (s: string) => new Date(`${s}T00:00:00Z`).toLocaleDateString("en-GB", { day: "2-digit", month: "short", timeZone: "UTC" });

export function csv(name: string, rows: Row[]) {
  if (!rows.length) return;
  const cols = Object.keys(rows[0]);
  // Quote everything, and stop spreadsheets from running cells that look like formulas.
  const cell = (v: unknown) => `"${String(v ?? "").replace(/"/g, '""').replace(/^([=+@])/, "'$1")}"`;
  const text = [cols.map(cell).join(","), ...rows.map((r) => cols.map((c) => cell(r[c])).join(","))].join("\n");
  const a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob([text], { type: "text/csv" }));
  a.download = name;
  a.click();
  URL.revokeObjectURL(a.href);
}
