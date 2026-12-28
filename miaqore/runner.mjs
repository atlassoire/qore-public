import { spawn, execFileSync } from "node:child_process";
import fs from "node:fs";

const { MQ_URL, MQ_TOKEN, GH_TOKEN, GITHUB_REPOSITORY, GITHUB_REF_NAME, ROLE = "a" } = process.env;
const gha = !!process.env.GITHUB_ACTIONS;
const run = process.env.GITHUB_RUN_ID || "vps-" + process.pid;
const born = Date.now();
const procs = new Map();
let lastOk = Date.now(), hopped = false, busy = false;

const call = (path, body) => fetch(MQ_URL + "/api/runner/" + path, { method: body ? "POST" : "GET", headers: { Authorization: "Bearer " + MQ_TOKEN }, body: body && JSON.stringify(body), signal: AbortSignal.timeout(20000) });
const log = (project, line) => call("log", { project, line: line.slice(0, 1000) }).catch(() => {});

function stop(id) {
  const p = procs.get(id);
  if (!p) return;
  procs.delete(id);
  try { process.kill(-p.child.pid, "SIGTERM"); } catch {}
  p.tunnel?.kill();
}

async function tunnel(x) {
  if (!fs.existsSync("cloudflared")) execFileSync("bash", ["-c", "curl -fsSL -o cloudflared https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64 && chmod +x cloudflared"]);
  const t = spawn("./cloudflared", ["tunnel", "--no-autoupdate", "--url", "http://127.0.0.1:" + x.port]);
  t.stderr.on("data", (d) => {
    const m = String(d).match(/https:\/\/[a-z0-9-]+\.trycloudflare\.com/);
    if (m) call("url", { project: x.id, url: m[0] }).catch(() => {});
  });
  return t;
}

async function start(x) {
  const dir = "work/" + x.id + "/" + x.version;
  if (!fs.existsSync(dir)) {
    const r = await call("version/" + x.version);
    if (!r.ok) return log(x.id, "Couldn't fetch the version");
    const base = "work/" + x.id;
    const old = fs.existsSync(base) && fs.readdirSync(base).filter((n) => !n.endsWith(".zip")).map((n) => base + "/" + n).sort((a, b) => fs.statSync(b).mtimeMs - fs.statSync(a).mtimeMs)[0];
    fs.mkdirSync(dir, { recursive: true });
    if (old) execFileSync("cp", ["-a", old + "/.", dir]);
    fs.writeFileSync(dir + ".zip", Buffer.from(await r.arrayBuffer()));
    execFileSync("unzip", ["-o", "-q", dir + ".zip", "-d", dir]);
  }
  if (!fs.existsSync(dir + "/start.sh")) return log(x.id, "No start.sh at the top of the zip");
  const child = spawn("bash", ["start.sh"], { cwd: dir, detached: true, env: { PATH: process.env.PATH, HOME: home, PORT: String(x.port), ...x.secrets } });
  const clean = (t) => Object.values(x.secrets).reduce((s, v) => s.split(v).join("***"), t);
  let buf = "";
  const take = (d) => { buf = (buf + d).slice(-4000); };
  child.stdout.on("data", take);
  child.stderr.on("data", take);
  const flush = setInterval(() => { if (buf) { log(x.id, clean(buf)); buf = ""; } }, 10000);
  const entry = { child, version: x.version, dead: 0 };
  child.on("exit", (code) => { clearInterval(flush); entry.dead = Date.now(); log(x.id, clean(buf) + " exited " + code); });
  procs.set(x.id, entry);
  if (x.web) entry.tunnel = await tunnel(x);
}

const root = process.env.HOME + "/qore", home = root + "/home", sroot = process.env.HOME + "/.qore-store";
fs.mkdirSync(home, { recursive: true });
process.chdir(root);
let store = null, saver = null;
const py = (args) => spawn("python3", [sroot + "/code/scripts/store_sync.py", ...args], { env: store, stdio: ["ignore", fs.openSync(sroot + "/store.log", "a"), fs.openSync(sroot + "/store.log", "a")] });
const wait = (p) => new Promise((ok) => p.on("close", ok).on("error", () => ok(1)));

async function openStore() {
  const d = await (await call("store")).json();
  if (!d.ok) return console.log("State is NOT being saved: " + d.why);
  fs.mkdirSync(sroot + "/code", { recursive: true });
  fs.writeFileSync(sroot + "/code.tgz", Buffer.from(d.code, "base64"));
  execFileSync("tar", ["-xzf", sroot + "/code.tgz", "-C", sroot + "/code"]);
  const [owner, name] = d.repo.split("/");
  store = { PATH: process.env.PATH, HOME: process.env.HOME, GH_OWNER: owner, PRIVATE_REPO_NAME: name, SHIM_PAT: d.token, SHIM_ROOT: sroot, STORE_ROOTS: root, STORE_ENGINE: "1", STORE_SYS: "0" };
  const code = await wait(py(["restore", "--activate"]));
  if (code !== 0) throw new Error("restore failed with code " + code);
  await wait(py(["takeover"]));
  saver = py(["loop"]);
}

async function closeStore() {
  if (!saver) return;
  const done = wait(saver);
  saver.kill("SIGKILL");
  await done;
  console.log("Final save exit code " + (await wait(py(["save", "--final"]))));
}

async function tick() {
  const mins = (Date.now() - born) / 60000;
  if (gha && mins > 300 && !hopped) {
    const r = await fetch("https://api.github.com/repos/" + GITHUB_REPOSITORY + "/actions/workflows/miaqore.yml/dispatches", { method: "POST", headers: { Authorization: "Bearer " + GH_TOKEN, "User-Agent": "miaqore" }, body: JSON.stringify({ ref: GITHUB_REF_NAME, inputs: { role: ROLE === "a" ? "b" : "a" } }) }).catch(() => null);
    hopped = !!r && r.ok;
  }
  if (gha && mins > 330) {
    const pids = [...procs.values()].map((p) => p.child.pid);
    [...procs.keys()].forEach(stop);
    await new Promise((r) => setTimeout(r, 10000));
    pids.forEach((p) => { try { process.kill(-p, "SIGKILL"); } catch {} });
    shells.forEach((s) => { try { process.kill(-s.pid, "SIGKILL"); } catch {} });
    await closeStore();
    await call("beat", { run, release: true }).catch(() => {});
    process.exit(0);
  }
  try {
    const r = await call("beat", { run });
    if (!r.ok) throw new Error();
    const d = await r.json();
    lastOk = Date.now();
    const want = new Map((d.active ? d.projects : []).map((x) => [x.id, x]));
    for (const [id, p] of procs) if (!want.has(id) || want.get(id).version !== p.version || (p.dead && Date.now() - p.dead > 60000)) stop(id);
    latest = want;
    for (const x of want.values()) if (!procs.has(x.id) && !starting.has(x.id)) { starting.add(x.id); start(x).catch(() => {}).finally(() => starting.delete(x.id)); }
    if (d.shell) fast = Date.now() + 300000;
  } catch {
    if (Date.now() - lastOk > 40000) [...procs.keys()].forEach(stop);
  }
}

const shells = new Map();
let fast = 0, running = false, latest = new Map();
const starting = new Set();

async function command() {
  const d = await (await call("shell")).json();
  if (!d.next) return;
  const x = latest.get(d.next.project);
  const key = x ? x.id + "/" + x.version : "home";
  let sh = shells.get(key);
  if (!sh) {
    const cwd = x && fs.existsSync("work/" + key) ? "work/" + key : ".";
    sh = spawn("bash", [], { cwd, detached: true, env: { PATH: process.env.PATH, HOME: home, ...(x ? x.secrets : {}) } });
    sh.stdin.write("exec 2>&1\n");
    shells.set(key, sh);
  }
  let out = "";
  await new Promise((done) => {
    const end = () => { clearTimeout(timer); sh.stdout.off("data", take); sh.off("exit", end); done(); };
    const take = (c) => { out = (out + c).slice(-6000); if (/__MQ\d+ .*\n/.test(out)) end(); };
    const timer = setTimeout(() => { try { process.kill(-sh.pid, "SIGKILL"); } catch {} shells.delete(key); out += "\nStopped after 60 s"; end(); }, 60000);
    sh.stdout.on("data", take);
    sh.on("exit", () => { shells.delete(key); end(); });
    sh.stdin.write(d.next.cmd + "\necho __MQ$? $PWD\n");
  });
  for (const v of Object.values(x ? x.secrets : {})) out = out.split(v).join("***");
  await call("shell", { seq: d.next.seq, out: out.replace(/__MQ(\d+) (.*)\n/, "[exit $1] $2") });
}

await openStore();

setInterval(async () => { if (running || Date.now() > fast || Date.now() - lastOk > 40000) return; running = true; await command().catch(() => {}); running = false; }, 3000);

setInterval(async () => { if (busy) return; busy = true; await tick().catch(() => {}); busy = false; }, 15000);
