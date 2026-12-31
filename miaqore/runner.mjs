import { spawn, execFileSync } from "node:child_process";
import fs from "node:fs";
import { randomBytes } from "node:crypto";

const { MQ_URL, MQ_TOKEN, GH_TOKEN, GITHUB_REPOSITORY, GITHUB_REF_NAME, ROLE = "a" } = process.env;
const gha = !!process.env.GITHUB_ACTIONS;
const run = process.env.GITHUB_RUN_ID || "vps-" + process.pid;
const born = Date.now();
const procs = new Map(), dying = new Map(), crashes = new Map();
let sig = "";
let lastOk = Date.now(), hopped = false, busy = false;

const flushers = new Set();
let sock = null, seq = 0, pong = 0, gen = 0;
const waiting = new Map();
const call = (path, body) => sock?.readyState === 1 && /^(beat|log|hostlog|shell|url|term)$/.test(path) ? over(path, body) : http(path, body);
const over = (path, body) => new Promise((ok, no) => {
  const id = ++seq;
  const t = setTimeout(() => { waiting.delete(id); no(new Error("hub timeout")); }, 20000);
  waiting.set(id, (m) => { clearTimeout(t); ok(new Response(m.body, { status: m.status })); });
  sock.send(JSON.stringify({ v: 1, gen, id, path, body: body && JSON.stringify(body) }));
});
function connect() {
  if (typeof WebSocket !== "function") return;
  const s = new WebSocket(MQ_URL.replace(/^http/, "ws") + "/api/runner/ws", ["mq", MQ_TOKEN]);
  s.onopen = () => { sock = s; pong = Date.now(); };
  s.onmessage = (e) => {
    pong = Date.now();
    if (e.data === "pong") return;
    const m = JSON.parse(e.data);
    if (m.flush) { flushers.forEach((f) => f()); return; }
    if (m.changed) { lastBeat = 0; return; }
    waiting.get(m.id)?.(m);
    waiting.delete(m.id);
  };
  s.onerror = () => {};
  s.onclose = () => { if (sock === s) sock = null; setTimeout(connect, 20000 + Math.random() * 10000); };
}
setInterval(() => { if (sock?.readyState !== 1) return; if (Date.now() - pong > 40000) { sock.close(); sock = null; } else sock.send("ping"); }, 15000);
const http = (path, body) => fetch(MQ_URL + "/api/runner/" + path, { method: body ? "POST" : "GET", headers: { Authorization: "Bearer " + MQ_TOKEN, ...(gen ? { "X-Gen": String(gen) } : {}) }, body: body && JSON.stringify(body), signal: AbortSignal.timeout(20000) });
const log = (project, line) => call("log", { project, line: line.slice(0, 1000) }).catch(() => {});
const logAll = (project, text) => { for (let i = Math.max(0, text.length - 6000); i < text.length; i += 1000) log(project, text.slice(i, i + 1000)); };
let fails = 0, notBefore = 0, lastBeat = 0;
const backoff = () => { notBefore = Date.now() + Math.min(60000, 1000 * 2 ** Math.min(fails++, 6)) * (0.8 + Math.random() * 0.2); };

const note = (level, step, line) => call("hostlog", { level, step, line }).catch(() => {});

function stats() {
  try {
    const d = fs.statfsSync("."), mem = fs.readFileSync("/proc/meminfo", "utf8").match(/MemAvailable:\s+(\d+)/);
    return { disk: Math.round((d.bavail * d.bsize) / 1e8) / 10, mem: Math.round(mem[1] / 1024), node: process.version, arch: process.arch };
  } catch { return null; }
}

function stop(id, why) {
  const p = procs.get(id);
  if (!p) return;
  procs.delete(id);
  log(id, "Stopping: " + why);
  const { child } = p, signal = (s) => { try { process.kill(-child.pid, s); } catch {} };
  if (child.exitCode === null && child.signalCode === null) dying.set(id, new Promise((done) => {
    const force = setTimeout(() => signal("SIGKILL"), 2000);
    child.once("exit", () => { clearTimeout(force); signal("SIGKILL"); done(); });
  }));
  signal("SIGTERM");
  p.tunnel?.kill();
}

let fetching = null;
function cloudflared() {
  if (fs.existsSync("cloudflared")) return Promise.resolve();
  return fetching || (fetching = new Promise((ok, no) => {
    spawn("bash", ["-c", "curl -fsSL --retry 5 -o cloudflared.part https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-" + (process.arch === "arm64" ? "arm64" : "amd64") + " && chmod +x cloudflared.part && mv cloudflared.part cloudflared"], { stdio: "inherit" })
      .on("error", no).on("exit", (code) => { fetching = null; code ? no(new Error("cloudflared download failed")) : ok(); });
  }));
}

async function tunnel(x) {
  await cloudflared();
  const t = spawn("./cloudflared", ["tunnel", "--no-autoupdate", "--url", "http://127.0.0.1:" + x.port]);
  t.stderr.on("data", (d) => {
    const m = String(d).match(/https:\/\/[a-z0-9-]+\.trycloudflare\.com/);
    if (m) call("url", { project: x.id, url: m[0] }).catch(() => {});
  });
  return t;
}

async function start(x) {
  await dying.get(x.id);
  dying.delete(x.id);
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
  const child = spawn("bash", ["start.sh"], { cwd: dir, detached: true, env: { PATH: process.env.PATH, HOME: home, PORT: String(x.port), QORE_RUN_NOW: String(x.run_at || ""), ...x.secrets } });
  log(x.id, "Started");
  const clean = (t) => Object.values(x.secrets).reduce((s, v) => s.split(v).join("***"), t);
  let buf = "";
  let tail = "";
  const take = (d) => { buf = (buf + d).slice(-4000); tail = (tail + d).slice(-2000); };
  child.stdout.on("data", take);
  child.stderr.on("data", take);
  const send = () => { if (buf) { logAll(x.id, clean(buf)); buf = ""; } };
  const flush = setInterval(send, 60000);
  flushers.add(send);
  const entry = { child, version: x.version, dead: 0, wait: 60000 }, began = Date.now();
  child.on("exit", (code) => { clearInterval(flush); flushers.delete(send); entry.dead = Date.now(); logAll(x.id, clean(buf) + " exited " + code);
    if (code === 0 || procs.get(x.id) !== entry) return;
    const n = Date.now() - began < 300000 ? (crashes.get(x.id) || 0) + 1 : 1, lines = clean(tail).trim().split("\n");
    crashes.set(x.id, n);
    entry.wait = Math.min(60000 * 2 ** (n - 1), 900000);
    log(x.id, "Crashed (exit " + code + "), attempt " + n + ", retrying in " + entry.wait / 60000 + " min. Last error: " + (lines.filter((l) => /error/i.test(l)).pop() || lines.pop()).slice(0, 300));
  });
  procs.set(x.id, entry);
  if (x.web) entry.tunnel = await tunnel(x);
}

const root = process.env.HOME + "/qore", home = root + "/home", sroot = process.env.HOME + "/.qore-store";
fs.mkdirSync(home, { recursive: true });
process.chdir(root);
let store = null, saver = null;
const py = (args) => spawn("python3", [sroot + "/code/scripts/store_sync.py", ...args], { env: store, stdio: ["ignore", fs.openSync(sroot + "/store.log", "a"), fs.openSync(sroot + "/store.log", "a")] });
const wait = (p) => new Promise((ok) => p.on("close", ok).on("error", () => ok(1)));

let ready = false, publish = () => {}, resend = () => {};

async function openStore() {
  const d = await (await call("store")).json();
  if (!d.ok) return note("error", "restore", "State is NOT being saved: " + d.why);
  fs.mkdirSync(sroot + "/code", { recursive: true });
  fs.writeFileSync(sroot + "/code.tgz", Buffer.from(d.code, "base64"));
  execFileSync("tar", ["-xzf", sroot + "/code.tgz", "-C", sroot + "/code"]);
  const [owner, name] = d.repo.split("/");
  store = { PATH: process.env.PATH, HOME: process.env.HOME, GH_OWNER: owner, PRIVATE_REPO_NAME: name, SHIM_PAT: d.token, SHIM_ROOT: sroot, STORE_ROOTS: root, STORE_ENGINE: "1", STORE_SYS: "0" };
  const code = await wait(py(["restore", "--activate"]));
  if (code !== 0) { await note("error", "restore", "Restoring saved files failed with code " + code); throw new Error("restore failed"); }
  await wait(py(["takeover"]));
  saver = py(["loop"]);
}

async function closeStore() {
  if (!saver) return;
  const done = wait(saver);
  saver.kill("SIGKILL");
  await done;
  const code = await wait(py(["save", "--final"]));
  await note(code ? "error" : "info", "save", code ? "Final save failed with code " + code : "Final save done");
}

async function leave() {
  const pids = [...procs.values()].map((p) => p.child.pid);
  [...procs.keys()].forEach((id) => stop(id, "runner leaving"));
  await new Promise((r) => setTimeout(r, 3000));
  pids.forEach((p) => { try { process.kill(-p, "SIGKILL"); } catch {} });
  shells.forEach((s) => { try { process.kill(-s.pid, "SIGKILL"); } catch {} });
  await closeStore();
  await call("beat", { run, release: true }).catch(() => {});
  process.exit(0);
}

async function tick() {
  const mins = (Date.now() - born) / 60000;
  if (gha && mins > 300 && !hopped) {
    const r = await fetch("https://api.github.com/repos/" + GITHUB_REPOSITORY + "/actions/workflows/miaqore.yml/dispatches", { method: "POST", headers: { Authorization: "Bearer " + GH_TOKEN, "User-Agent": "miaqore" }, body: JSON.stringify({ ref: GITHUB_REF_NAME, inputs: { role: ROLE === "a" ? "b" : "a" } }) }).catch(() => null);
    hopped = !!r && r.ok;
  }
  if (gha && mins > 330) await leave();
  try {
    const r = await call("beat", { run, waiting: !live && !ready, stats: stats(), have: latest.size ? prs : "" });
    if (!r.ok) throw new Error();
    fails = 0; notBefore = 0;
    const d = await r.json();
    if (d.same) d.projects = [...latest.values()];
    if (d.prs) prs = d.prs;
    lastOk = Date.now();
    if (d.stop) { if (!gha && !live && !ready) return; await note("info", "stopped", "Host is saving and shutting down"); return leave(); }
    sig = d.sig || "";
    if (d.gen) gen = d.gen;
    if (d.active && ready && store && !saver) saver = py(["loop"]);
    live = !!d.active;
    if (live && d.term === false) resend(); else publish();
    if (!ready) return;
    if (gha && hopped && d.handover) await leave();
    const want = new Map((d.active ? d.projects : []).map((x) => [x.id, x]));
    for (const [id, p] of procs) {
      if (want.has(id) && want.get(id).version !== p.version) crashes.delete(id);
      const why = !d.active ? "host lease not held" : !want.has(id) ? "project no longer listed" : want.get(id).version !== p.version ? "version changed" : p.dead && Date.now() - p.dead > p.wait ? "retrying after exit" : "";
      if (why) stop(id, why);
    }
    latest = want;
    for (const [id, x] of want) { if (revs.has(id) && revs.get(id) !== x.rev) { crashes.delete(id); stop(id, "restart requested"); } revs.set(id, x.rev); }
    for (const x of want.values()) if (!procs.has(x.id) && !starting.has(x.id)) { starting.add(x.id); start(x).catch(() => {}).finally(() => starting.delete(x.id)); }
    if (d.shell) fast = Date.now() + 300000;
  } catch {
    backoff();
    if (Date.now() - lastOk > 40000) [...procs.keys()].forEach((id) => stop(id, "no heartbeat for 40 s"));
  }
}

setInterval(() => { if (Date.now() - lastOk <= 40000) return; [...procs.keys()].forEach((id) => stop(id, "no heartbeat for 40 s")); saver?.kill("SIGKILL"); saver = null; }, 5000);

const shells = new Map();
let live = false, fast = 0, running = false, latest = new Map(), prs = "";
const starting = new Set(), revs = new Map();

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
    sh.stdin.write("{ :\n" + d.next.cmd + "\n} </dev/null\necho __MQ$? $PWD\n");
  });
  for (const v of Object.values(x ? x.secrets : {})) out = out.split(v).join("***");
  await call("shell", { seq: d.next.seq, out: out.replace(/__MQ(\d+) (.*)\n/, "[exit $1] $2") });
}


setInterval(async () => { if (running || Date.now() > fast || Date.now() - lastOk > 40000) return; running = true; await command().catch(() => {}); running = false; }, 3000);

process.on("SIGTERM", () => leave());

const MARK = "/tmp/miaqore-restoring";
fs.writeFileSync(MARK, "");

const beat = async () => { if (busy) return; busy = true; await tick().catch(() => {}); busy = false; };
const TERM_PY = String.raw`
import base64,fcntl,hashlib,json,os,pty,signal,socketserver,struct,subprocess,termios,threading
KEY=os.environ.pop("TERM_KEY");S={};L=threading.Lock()
def frame(c,d,op=2):
    n=len(d)
    h=bytes([128|op,n]) if n<126 else bytes([128|op,126])+struct.pack(">H",n) if n<65536 else bytes([128|op,127])+struct.pack(">Q",n)
    c.sendall(h+d)
class Shell:
    def __init__(s,i):
        s.m,t=pty.openpty();s.buf=b"";s.cs=[];s.l=threading.Lock()
        if os.path.exists("/tmp/miaqore-restoring"):s.buf=b"restoring files...\r\n"
        s.p=subprocess.Popen(["bash","-l"],stdin=t,stdout=t,stderr=t,cwd=os.environ["HOME"],env=dict(os.environ,TERM="xterm-256color"),start_new_session=True,preexec_fn=lambda:fcntl.ioctl(0,termios.TIOCSCTTY,0))
        os.close(t);threading.Thread(target=s.pump,args=(i,),daemon=True).start()
    def warn(s):
        while s.p.poll() is None:
            if os.path.exists("/tmp/miaqore-swap"):
                d=b"\r\n[Qore] The host swaps in about 5 minutes. Save your work.\r\n"
                with s.l:
                    s.buf=(s.buf+d)[-200000:]
                    for c in list(s.cs):
                        try:frame(c,d)
                        except OSError:s.cs.remove(c)
                return
            __import__("time").sleep(10)
    def pump(s,i):
        threading.Thread(target=s.warn,daemon=True).start()
        while True:
            try:d=os.read(s.m,4096)
            except OSError:d=b""
            if not d:break
            with s.l:
                s.buf=(s.buf+d)[-200000:]
                for c in list(s.cs):
                    try:frame(c,d)
                    except OSError:s.cs.remove(c)
        with L:S.pop(i,None)
        for c in s.cs:
            try:frame(c,b"",8);c.shutdown(2)
            except OSError:pass
class H(socketserver.StreamRequestHandler):
    def handle(s):
        path=(s.rfile.readline().split()+[b"",b""])[1].decode("latin1");h={}
        while True:
            x=s.rfile.readline().strip()
            if not x:break
            k,_,v=x.decode("latin1").partition(":");h[k.lower()]=v.strip()
        k=h.get("sec-websocket-key")
        if not k:return s.wfile.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
        q=path.strip("/").split("/")
        if len(q)!=2 or q[0]!=KEY:return s.wfile.write(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
        a=base64.b64encode(hashlib.sha1((k+"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest())
        c=s.connection
        c.sendall(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "+a+b"\r\n\r\n")
        with L:sh=S.get(q[1]) or S.setdefault(q[1],Shell(q[1]))
        with sh.l:
            frame(c,sh.buf)
            sh.cs.append(c)
        gone=threading.Event()
        def ping():
            while not gone.wait(30):
                try:
                    with sh.l:frame(c,b"",9)
                except OSError:break
        threading.Thread(target=ping,daemon=True).start()
        msg=b""
        try:
            while True:
                b=s.rfile.read(2)
                if len(b)<2:break
                op,n=b[0]&15,b[1]&127
                if n>125:n=int.from_bytes(s.rfile.read(2 if n==126 else 8),"big")
                if n>1000000 or op==8:break
                m=s.rfile.read(4);d=bytes(v^m[i%4] for i,v in enumerate(s.rfile.read(n)))
                if op==9:
                    with sh.l:frame(c,d,10)
                if op>2:continue
                msg+=d
                if not b[0]&128:continue
                j,msg=json.loads(msg),b""
                if "i" in j:
                    v=j["i"].encode()
                    while v:v=v[os.write(sh.m,v):]
                if "r" in j:fcntl.ioctl(sh.m,termios.TIOCSWINSZ,struct.pack("HHHH",j["r"][1],j["r"][0],0,0))
                if "x" in j:os.killpg(sh.p.pid,signal.SIGKILL)
        except (OSError,ValueError):pass
        finally:
            gone.set()
            with sh.l:
                if c in sh.cs:sh.cs.remove(c)
class V(socketserver.ThreadingTCPServer):
    allow_reuse_address=True;daemon_threads=True
V(("127.0.0.1",7681),H).serve_forever()
`;

const TERM_KEY = randomBytes(24).toString("hex");
let server = null;
async function openTerminal() {
  if (!server || server.exitCode !== null || server.signalCode) {
    fs.writeFileSync("/tmp/miaqore-term.py", TERM_PY);
    if (gha) setTimeout(() => { try { fs.writeFileSync("/tmp/miaqore-swap", ""); } catch {} }, Math.max(0, born + 295 * 60000 - Date.now()));
    server = spawn("python3", ["/tmp/miaqore-term.py"], { env: { PATH: process.env.PATH, HOME: home, TERM_KEY }, stdio: ["ignore", "inherit", "inherit"] });
    server.on("error", () => { server = null; });
  }
  let dead = null;
  let t = null, address = "", up = false, sent = false, sending = false, watch = null;
  try {
    await new Promise((ok, no) => {
      dead = () => no(new Error("terminal server stopped"));
      server.once("error", dead).once("exit", dead);
      cloudflared().then(() => {
        t = spawn("./cloudflared", ["tunnel", "--no-autoupdate", "--url", "http://127.0.0.1:7681"]);
        t.on("error", no).on("exit", () => no(new Error("tunnel stopped")));
        let seen = "";
        t.stderr.on("data", (d) => {
          seen = (seen + d).slice(-8000);
          const m = seen.match(/https:\/\/(?!api\.)[a-z0-9-]+\.trycloudflare\.com/);
          if (m && !address) { address = m[0]; setTimeout(go, 15000); }
          if (address && !up && /Registered tunnel connection/.test(seen)) setTimeout(go, 4000);
        });
      }).catch(no);
      // Never look the new name up before it exists: resolvers remember a miss for many minutes.
      const go = () => { if (up) return; up = true; console.log("Terminal tunnel is up"); publish(); };
      publish = async () => {
        if (!up || !live || sent || sending) return;
        sending = true;
        sent = await call("term", { url: address, key: TERM_KEY, run }).then((r) => r.ok).catch(() => false);
        sending = false;
        if (!sent) setTimeout(publish, 2000);
      };
      resend = () => { sent = false; publish(); };
      // Replace a tunnel that answered before and has stopped answering.
      let good = false, bad = 0;
      watch = setInterval(async () => {
        if (!up) return;
        const fine = await fetch(address, { signal: AbortSignal.timeout(8000) }).then((r) => r.ok).catch(() => false);
        if (fine) { good = true; bad = 0; } else if (good && ++bad >= 3) no(new Error("tunnel stopped answering"));
      }, 60000);
    });
  } finally {
    publish = resend = () => {};
    clearInterval(watch);
    server?.off("error", dead).off("exit", dead);
    t?.kill();
  }
}

function startTerminal() { openTerminal().catch((e) => { note("error", "terminal", "Terminal unavailable: " + e.message); setTimeout(startTerminal, 10000); }); }
startTerminal();
setInterval(() => { if (Date.now() >= notBefore && Date.now() - lastBeat >= (live || !lastBeat ? 14000 : 59000)) { lastBeat = Date.now(); beat(); } }, 1000);
for (;;) {
  await beat();
  if (live) break;
  await new Promise((ok) => setTimeout(ok, 2000));
}
await note("info", "restore", "Restoring saved files");
await openStore();
fs.rmSync(MARK, { force: true });
ready = true;
connect();
note("info", "online", "Host is ready");
beat();

// The server holds this request open and answers as soon as something changes.
(async () => {
  for (;;) {
    const d = sig && live && !sock && Date.now() >= notBefore ? await call("wait?sig=" + encodeURIComponent(sig)).then((x) => { if (!x.ok) { backoff(); return null; } return x.json(); }).catch(() => { backoff(); return null; }) : null;
    if (d && d.changed) await beat();
    if (!d || d.changed) await new Promise((ok) => setTimeout(ok, 1000));
  }
})();
