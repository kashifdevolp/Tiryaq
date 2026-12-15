import {
  Bell, ChartLine, ChevronDown, ChevronsLeft, ChevronsRight, Database, HeartPulse, House, LogOut, Moon, ScrollText, Search, Siren, Sun, Users as People,
  type LucideIcon,
} from "lucide-react";
import { StrictMode, useCallback, useEffect, useRef, useState, type ComponentType, type FormEvent, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { ApiError, call, isClosed, when, type Action, type Job, type Me, type Snapshot } from "./api";
import { Audit, Data, Health, Incidents, SalesHistory, Users, type PageProps } from "./pages";
import { title } from "./ui";
import { Dashboard, Flow, useLive } from "./live";
import "./styles.css";

interface PageInfo { view: ComponentType<PageProps>; icon: LucideIcon; group: string; note: string }
const PAGES: Record<string, PageInfo> = {
  Dashboard: { view: Dashboard, icon: House, group: "", note: "What the pipeline is doing right now" },
  Incidents: { view: Incidents, icon: Siren, group: "Operations", note: "Find, approve and heal bad data" },
  "System health": { view: Health, icon: HeartPulse, group: "Operations", note: "Tables, runs and the writer" },
  "Sales history": { view: SalesHistory, icon: ChartLine, group: "Data and analytics", note: "Finished days, by city and category" },
  Data: { view: Data, icon: Database, group: "Data and analytics", note: "Browse any table with its trust flag" },
  "Audit log": { view: Audit, icon: ScrollText, group: "Data and analytics", note: "Who did what, and when" },
  Users: { view: Users, icon: People, group: "Configuration", note: "Accounts and roles" },
};
const DOING: Record<Action, string> = {
  detect: "Looking for problems", preview: "Preparing the fix", approve: "Recording approval", dismiss: "Closing the incident",
  heal: "Healing the affected rows", prove: "Rebuilding every table to compare",
};

function Login({ done }: { done: () => void }) {
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  async function submit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    const f = new FormData(e.currentTarget);
    setBusy(true);
    try { await call("/login", "POST", { name: f.get("name"), password: f.get("password") }); done(); }
    catch (err) { setError((err as Error).message); setBusy(false); }
  }
  return (
    <main className="login">
      <Flow />
      <form className="card stack" onSubmit={submit}>
        <div><h1>Tiryaq</h1><p>Find bad data, fix only what it touched, and prove the result.</p></div>
        <label className="field">Name<input name="name" required autoFocus autoComplete="username" /></label>
        <label className="field">Password<input name="password" type="password" required autoComplete="current-password" /></label>
        {error && <p className="error" role="alert">{error}</p>}
        <button className="primary" disabled={busy}>{busy ? "Signing in" : "Sign in"}</button>
      </form>
    </main>
  );
}

/** Finds pages, incidents and cities. */
function Finder({ pages, snap, go, open }: { pages: string[]; snap: Snapshot | null; go: PageProps["go"]; open: PageProps["open"] }) {
  const [q, setQ] = useState("");
  const [show, setShow] = useState(false);
  const input = useRef<HTMLInputElement>(null);
  useEffect(() => {
    const key = (e: KeyboardEvent) => {
      if (e.key === "/" && !/INPUT|SELECT|TEXTAREA/.test((e.target as HTMLElement).tagName)) { e.preventDefault(); input.current?.focus(); }
    };
    addEventListener("keydown", key);
    return () => removeEventListener("keydown", key);
  }, []);
  const has = (s: string) => s.toLowerCase().includes(q.trim().toLowerCase());
  const hits: [string, string, () => void][] = !q.trim() ? [] : [
    ...pages.filter(has).map((p): [string, string, () => void] => [p, "Page", () => go(p)]),
    ...(snap?.incidents ?? []).filter((i) => has(`${i.incident_id} ${title(i)} ${i.sale_date}`)).reverse()
      .map((i): [string, string, () => void] => [`${i.incident_id}  ${title(i)}`, "Incident", () => open(i.incident_id)]),
    ...[...new Set(snap?.daily.map((d) => d.city))].filter(has).map((c): [string, string, () => void] => [c, "City data", () => go("Data", c)]),
  ].slice(0, 8);
  const pick = (act: () => void) => { act(); setQ(""); setShow(false); input.current?.blur(); };
  return (
    <form className="finder" role="search" onSubmit={(e) => { e.preventDefault(); if (hits[0]) pick(hits[0][2]); }}
      onBlur={(e) => { if (!e.currentTarget.contains(e.relatedTarget)) setShow(false); }} onKeyDown={(e) => e.key === "Escape" && setShow(false)}>
      <Search size={17} aria-hidden />
      <input ref={input} value={q} aria-label="Search" placeholder="Search incidents, cities or pages" onFocus={() => setShow(true)} onChange={(e) => { setQ(e.target.value); setShow(true); }} />
      {show && q.trim() && <div className="menu">
        {hits.length ? hits.map(([text, kind, act]) => <button type="button" key={kind + text} onClick={() => pick(act)}><span>{text}</span><small>{kind}</small></button>) : <p>No matches</p>}
      </div>}
    </form>
  );
}

/** A button with a panel that closes on Escape or when focus leaves. */
function Menu({ label, face, children }: { label: string; face: ReactNode; children: (close: () => void) => ReactNode }) {
  const [on, setOn] = useState(false);
  return (
    <div className="pop" onBlur={(e) => { if (!e.currentTarget.contains(e.relatedTarget)) setOn(false); }} onKeyDown={(e) => e.key === "Escape" && setOn(false)}>
      <button className="plain" aria-label={label} aria-expanded={on} onClick={(e) => { e.currentTarget.focus(); setOn(!on); }}>{face}</button>
      {on && <div className="menu right" tabIndex={-1}>{children(() => setOn(false))}</div>}
    </div>
  );
}

function App() {
  const [me, setMe] = useState<Me | null | undefined>(undefined);
  const [snap, setSnap] = useState<Snapshot | null>(null);
  const [page, setPage] = useState("Dashboard");
  const [selected, setSelected] = useState<string | null>(null);
  const [job, setJob] = useState<Job | null>(null);
  const [toast, setToast] = useState<[string, string] | null>(null);
  const [text, setText] = useState("");
  const [slim, setSlim] = useState(() => localStorage.getItem("slim") === "1");
  useEffect(() => localStorage.setItem("slim", slim ? "1" : "0"), [slim]);
  const feed = useLive(!!me);
  const [offline, setOffline] = useState("");
  const [theme, setTheme] = useState(() => localStorage.getItem("theme") ?? "dark");
  useEffect(() => { document.documentElement.dataset.theme = theme; localStorage.setItem("theme", theme); }, [theme]);

  const fail = useCallback((e: unknown) => {
    const err = e as ApiError;
    if (err.status === 401) { setMe(null); setSnap(null); setJob(null); }
    else setOffline(err.status === 503 ? "" : err.message);
  }, []);
  const whoami = useCallback(() => call<Me>("/me").then(setMe).catch((e) => { if (e.status === 401) setMe(null); else { setMe(null); setOffline(e.message); } }), []);
  const refresh = useCallback(() => call<Snapshot>("/snapshot").then((s) => { setSnap(s); setOffline(""); }).catch(fail), [fail]);

  useEffect(() => { whoami(); }, [whoami]);
  useEffect(() => {
    if (!me) return;
    refresh();
    const t = setInterval(refresh, snap ? 4000 : 1500);
    return () => clearInterval(t);
  }, [me, !snap, refresh]);
  useEffect(() => {
    if (!job) return;
    const t = setInterval(async () => {
      try {
        const now = (await call<Job[]>("/jobs")).find((j) => j.id === job.id);
        if (now?.state === "queued" || now?.state === "running") return;
        await refresh();
        setToast(now?.state === "done" ? ["ok", now.message ?? "Done"] : ["error", now?.message ?? "The server restarted. Check the incident before trying again."]);
        setJob(null);
      } catch (e) { fail(e); }
    }, 1000);
    return () => clearInterval(t);
  }, [job, refresh, fail]);
  useEffect(() => {
    if (!toast) return;
    const t = setTimeout(() => setToast(null), 8000);
    return () => clearTimeout(t);
  }, [toast]);

  if (me === undefined) return null;
  if (!me) return <Login done={whoami} />;
  const run = (action: Action, incident?: string, note?: string) => {
    setToast(null);
    call<Job>("/jobs", "POST", { action, incident, note }).then(setJob).catch((e) => { fail(e); setToast(["error", e.message]); });
  };
  const open = (id: string | null) => { setSelected(id); setPage("Incidents"); window.scrollTo(0, 0); };
  const go = (to: string, find = "") => { setPage(to); setText(find); setSelected(null); window.scrollTo(0, 0); };
  const View = PAGES[page].view;
  const active = snap?.incidents.filter((i) => !isClosed(i.state)) ?? [];
  const allowed = Object.keys(PAGES).filter((p) => p !== "Users" || me.can.includes("users"));
  const groups = [...new Set(allowed.map((p) => PAGES[p].group))];
  const signOut = () => call("/logout", "POST").finally(() => { setMe(null); setSnap(null); });
  const status = !feed.online ? ["bad", "Offline"] : feed.live ? ["", "Live"] : ["still", "Live feed off"];
  return (
    <div className={`shell ${slim ? "slim" : ""}`}>
      <nav aria-label="Main">
        <div className="brand">
          <svg width="22" height="22" viewBox="0 0 28 28" aria-hidden><path d="M4 6 H24 M14 6 V23" stroke="currentColor" strokeWidth="3.5" fill="none" /><circle cx="14" cy="23" r="3" fill="var(--series)" /></svg>
          <span>Tiryaq</span>
          <button className="plain fold" aria-label={slim ? "Expand menu" : "Collapse menu"} onClick={() => setSlim(!slim)}>{slim ? <ChevronsRight size={17} /> : <ChevronsLeft size={17} />}</button>
        </div>
        {groups.map((g) => (
          <div key={g} className="group">
            {g && <h3>{g}</h3>}
            {allowed.filter((p) => PAGES[p].group === g).map((p) => {
              const Icon = PAGES[p].icon;
              return (
                <button key={p} title={slim ? p : undefined} aria-current={p === page ? "page" : undefined} onClick={() => go(p)}>
                  <Icon size={17} strokeWidth={1.75} aria-hidden /><span>{p}</span>{p === "Incidents" && active.length > 0 && <em>{active.length}</em>}
                </button>
              );
            })}
          </div>
        ))}
        <div className="foot">
          <div className={`link-state ${feed.online ? "" : "bad"}`}><i /><div><strong>{feed.online ? "API connected" : "API not reachable"}</strong><small>{snap ? `Data read ${when(snap.updated_at).slice(-8)}` : "Engine starting"}</small></div></div>
          <div className="me"><b>{me.name[0].toUpperCase()}</b><div><strong>{me.name}</strong><small>{me.role}</small></div></div>
          <button className="out" onClick={signOut} title="Sign out"><LogOut size={16} aria-hidden /><span>Sign out</span></button>
        </div>
      </nav>
      <div className="body">
      <div className="bar">
        <Finder pages={allowed} snap={snap} go={go} open={open} />
        <span className={`chip ${status[0]}`}><i />{status[1]}</span>
        <Menu label={`${active.length} open incidents`} face={<><Bell size={20} />{active.length > 0 && <em>{active.length}</em>}</>}>
          {(close) => active.length ? [...active].reverse().slice(0, 8).map((i) => <button key={i.incident_id} onClick={() => { close(); open(i.incident_id); }}><span>{title(i)}</span><small>{i.detail}</small></button>) : <p>No open incidents</p>}
        </Menu>
        <Menu label="Account" face={<>{me.name}<ChevronDown size={16} /></>}>
          {() => <>
            <button onClick={() => setTheme(theme === "dark" ? "light" : "dark")}><span>{theme === "dark" ? "Light mode" : "Dark mode"}</span>{theme === "dark" ? <Sun size={16} /> : <Moon size={16} />}</button>
            <button onClick={signOut}><span>Sign out</span><LogOut size={16} /></button>
          </>}
        </Menu>
      </div>
      <main>
        <header className="top"><h1>{page}</h1><p>{PAGES[page].note}</p></header>
        {offline && <p className="banner" role="alert">{offline}. Showing the last known data.</p>}
        {snap ? <div className="page" key={page + (selected ?? "") + text}><View snap={snap} me={me} busy={job?.action ?? null} run={run} open={open} selected={selected} feed={feed} go={go} text={text} /></div>
          : <section className="card"><p>Starting the data engine. This takes about half a minute.</p><div className="skeleton" /></section>}
      </main>
      </div>
      {(job || toast) && <div className={`toast ${job ? "" : toast![0]}`} role="status">{job ? <><span className="spin" />{DOING[job.action]}</> : toast![1]}</div>}
    </div>
  );
}

createRoot(document.getElementById("root")!).render(<StrictMode><App /></StrictMode>);
