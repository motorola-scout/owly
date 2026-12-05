mod ipc;
mod radio_ctl;
use radio_ctl::RadioCtl;
use scoutdrop_core::{Config, Selection, parse_config};
use serde_json::{json, Value};
use std::{collections::{HashMap, HashSet}, fs::{self, File, OpenOptions}, io::{BufRead, BufReader, Write}, os::fd::{FromRawFd, OwnedFd}, os::unix::net::{UnixListener, UnixStream}, path::{Path, PathBuf}, process::{Child, Command, Stdio}, sync::{Arc, Mutex, atomic::{AtomicU64, Ordering}}, thread, time::{Duration, Instant, SystemTime, UNIX_EPOCH}};

struct State { config: Config, defaults: String, runtime: String, override_path: PathBuf, selection: Option<Selection>, daemon: Option<Child>, radio: Option<Child>, active: HashMap<u32, String>, transfers: u64, log_level: String, leases: HashSet<u64>, idle_since: Instant, clients: usize }
type Shared = Arc<Mutex<State>>;
fn read(path: &Path) -> String { fs::read_to_string(path).unwrap_or_default() }
static NEXT_ID: AtomicU64 = AtomicU64::new(1);
fn now() -> u64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() }
fn safe_id(s: &str) -> bool { !s.is_empty() && s.len() < 100 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') }
fn file_name(s: &str) -> String { Path::new(s).file_name().and_then(|x| x.to_str()).filter(|x| !x.is_empty() && *x != "." && *x != "..").unwrap_or("file").to_string() }
fn reply(sock: &UnixStream, id: &Value, result: Result<Value, String>) { let mut v = match result { Ok(mut v) => { v["ok"] = json!(true); v }, Err(e) => json!({"ok":false,"error":e}) }; if !id.is_null() { v["id"] = id.clone(); } let _ = ipc::write_line(sock, &v.to_string(), &[]); }
fn owly(config: &Config) -> String { config.paths.unknown.get("owly").and_then(|v| v.as_str()).unwrap_or("/system_ext/bin/scoutdrop-tools/owly").into() }
fn owlyd(config: &Config) -> String { config.paths.unknown.get("owlyd").and_then(|v| v.as_str()).unwrap_or("/system_ext/bin/scoutdrop-tools/owlyd").into() }
fn peer(config: &Config) -> String { format!("{}/owly.sock", config.state_dir) }
fn terminate(child: &mut Option<Child>) { if let Some(mut child) = child.take() { let _ = child.kill(); let _ = child.wait(); } }
fn stop(s: &mut State) {
    for pid in s.active.keys() { let _ = nix::sys::signal::kill(nix::unistd::Pid::from_raw(*pid as i32), nix::sys::signal::Signal::SIGKILL); }
    terminate(&mut s.radio); terminate(&mut s.daemon);
    RadioCtl { config: &s.config }.stop(s.selection.as_ref()); s.selection = None; s.leases.clear(); s.idle_since = Instant::now();
    let _ = fs::remove_file(peer(&s.config));
}
fn start(s: &mut State) -> Result<Value, String> {
    if s.selection.is_some() { return Ok(json!({"status":"up"})); }
    let selection = RadioCtl { config: &s.config }.start()?;
    s.selection = Some(selection);
    let result = (|| {
        fs::create_dir_all(&s.config.state_dir).map_err(|e| e.to_string())?;
        // Owly has its own strict schema; write only its radio keys into the
        // daemon-private state directory and select it for both children.
        let mut combined: toml::Value = toml::from_str(&s.defaults).map_err(|e| format!("defaults: {e}"))?;
        let runtime: toml::Value = toml::from_str(&s.runtime).map_err(|e| format!("override: {e}"))?;
        scoutdrop_core::merge(&mut combined, runtime);
        let mut radio = toml::map::Map::new();
        for key in ["station", "allow_untested", "reconnect_after", "country", "channels", "aggregation", "tx_rate", "hostapd", "tx_amsdu", "tx_air_ahead_us", "tx_air_overhead_us", "awdl_mac", "standalone_freq"] { if let Some(value) = combined.get(key) { radio.insert(key.into(), value.clone()); } }
        radio.entry("station").or_insert(toml::Value::String("wlan0".into()));
        radio.entry("allow_untested").or_insert(toml::Value::Boolean(true));
        radio.insert("awdl_mac".into(), toml::Value::String(s.config.awdl_mac.clone()));
        radio.insert("standalone_freq".into(), toml::Value::Integer(i64::from(s.config.standalone_freq)));
        let owly_config = Path::new(&s.config.state_dir).join("owly-radio.toml");
        fs::write(&owly_config, toml::to_string(&toml::Value::Table(radio)).map_err(|e|e.to_string())?).map_err(|e|e.to_string())?;
        let sock = peer(&s.config); let _ = fs::remove_file(&sock);
        s.daemon = Some(Command::new(owlyd(&s.config)).env("RUST_LOG", &s.log_level).env("SCOUTDROP_OWLY_CONFIG", &owly_config).env("SCOUTDROP_QUIRKS_PATH", &s.config.quirks_path).args(["--socket", &sock, "--run-dir", &format!("{}/run", s.config.state_dir)]).stdin(Stdio::null()).spawn().map_err(|e| format!("owlyd: {e}"))?);
        for _ in 0..50 { if Path::new(&sock).exists() { break; } if s.daemon.as_mut().unwrap().try_wait().map_err(|e| e.to_string())?.is_some() { return Err("owlyd exited".into()); } thread::sleep(Duration::from_millis(100)); }
        if !Path::new(&sock).exists() { return Err("owlyd socket timeout".into()); }
        s.radio = Some(Command::new(owly(&s.config)).env("RUST_LOG", &s.log_level).env("SCOUTDROP_OWLY_CONFIG", &owly_config).env("SCOUTDROP_QUIRKS_PATH", &s.config.quirks_path).args(["--socket", &sock, "radio", "up"]).stdin(Stdio::null()).spawn().map_err(|e| format!("owly radio: {e}"))?);
        for _ in 0..200 { if Path::new("/sys/class/net/awdl0").exists() { return Ok(json!({"status":"up"})); } if s.radio.as_mut().unwrap().try_wait().map_err(|e| e.to_string())?.is_some() { return Err("owly radio exited".into()); } thread::sleep(Duration::from_millis(100)); }
        Err("awdl0 did not appear".into())
    })();
    if result.is_err() { stop(s); } result
}
struct Cleanup(PathBuf);
impl Drop for Cleanup { fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); } }
/// A receive session's inbox: removed when the session ends if nothing is left to fetch.
struct RemoveIfEmpty(PathBuf);
impl Drop for RemoveIfEmpty { fn drop(&mut self) { let _ = fs::remove_dir(&self.0); } }
fn paths(s: &State, transfer: &str) -> Result<PathBuf, String> { if !safe_id(transfer) { return Err("invalid transfer id".into()); } Ok(Path::new(&s.config.state_dir).join("in").join(transfer)) }
fn stream(sock: UnixStream, shared: Shared, request: Value, fds: Vec<OwnedFd>) -> Result<(), String> {
    let command = request["cmd"].as_str().unwrap_or("");
    if command != "send" && !fds.is_empty() { return Err("unexpected descriptors".into()); }
    let (config, selection, log_level) = { let s = shared.lock().unwrap(); (s.config.clone(), s.selection.clone(), s.log_level.clone()) };
    if selection.is_none() { return Err("radio is not running".into()); }
    let transfer = format!("{}-{}-{}", now(), std::process::id(), NEXT_ID.fetch_add(1, Ordering::Relaxed));
    let mut child_cmd = Command::new(owly(&config));
    // Owly keeps its receiver identity under $XDG_STATE_HOME/owly; HOME is "/"
    // (read-only) for root and unset for init services, so pin it to private state.
    child_cmd.env("XDG_STATE_HOME", Path::new(&config.state_dir).join("xdg"));
    // Owly spools outgoing archives with tempfile::tempfile(). init's TMPDIR doesn't survive:
    // bionic drops it from AT_SECURE processes (this service gains capabilities), and the
    // Android fallback /data/local/tmp is not ours. Pin it to the state directory.
    child_cmd.env("TMPDIR", &config.state_dir);
    child_cmd.env("SCOUTDROP_OWLY_CONFIG", Path::new(&config.state_dir).join("owly-radio.toml")).env("RUST_LOG", log_level); child_cmd.args(["--socket", &peer(&config)]);
    let mut cleanup = None; let mut inbox = None; let mut total = 0u64; let mut mimes = HashMap::new();
    match command {
        "browse" => { child_cmd.args(["browse", "--json", "--no-ble", "--seconds", &request["seconds"].as_u64().unwrap_or(15).to_string()]); }
        "receive" => { let dir = Path::new(&config.state_dir).join("in").join(&transfer); fs::create_dir_all(&dir).map_err(|e| e.to_string())?; inbox = Some(RemoveIfEmpty(dir.clone())); child_cmd.args(["receive", "--json", "--name", request["name"].as_str().unwrap_or("Scout"), "--dir", dir.to_str().ok_or("bad state path")?]); }
        "send" | "sendurl" => {
            let target = request["target"].as_str().ok_or("missing target")?;
            child_cmd.args(["send", "--json", "--no-ble", if target.len() == 17 && target.matches(':').count() == 5 { "--mac" } else { "--to" }, target]);
            if command == "sendurl" { child_cmd.args(["--url", request["url"].as_str().ok_or("missing url")?]); }
            else {
                let files = request["files"].as_array().ok_or("missing files")?; if files.is_empty() || files.len() != fds.len() { return Err("one descriptor per file required".into()); }
                let dir = Path::new(&config.state_dir).join("out").join(&transfer); fs::create_dir_all(&dir).map_err(|e| e.to_string())?; cleanup = Some(Cleanup(dir.clone()));
                for (i, (f, fd)) in files.iter().zip(fds).enumerate() {
                    let mut input = File::from(fd); use std::io::{Seek, SeekFrom}; input.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?; let metadata = input.metadata().map_err(|e| e.to_string())?;
                    if !metadata.is_file() || metadata.len() != f["size"].as_u64().ok_or("missing size")? { return Err("descriptor must be a regular file of the declared size".into()); }
                    total += metadata.len(); let name = file_name(f["name"].as_str().ok_or("missing name")?);
                    let sub = dir.join(i.to_string()); fs::create_dir_all(&sub).map_err(|e| e.to_string())?; let p = sub.join(name);
                    mimes.insert(p.to_string_lossy().to_string(), f["mime"].as_str().ok_or("missing mime")?.to_string());
                    let mut output = File::create(&p).map_err(|e| e.to_string())?; std::io::copy(&mut input, &mut output).map_err(|e| e.to_string())?; child_cmd.arg(p);
                }
            }
        }
        _ => return Err("unknown stream command".into())
    }
    child_cmd.env("SCOUTDROP_QUIRKS_PATH", &config.quirks_path).env("SCOUTDROP_FILE_MIMES", serde_json::to_string(&mimes).unwrap());
    let mut child = child_cmd.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().map_err(|e| e.to_string())?;
    let pid = child.id(); shared.lock().unwrap().active.insert(pid, command.into());
    let mut stdin = child.stdin.take().unwrap();
    if command == "receive" { let input = sock.try_clone().map_err(|e| e.to_string())?; thread::spawn(move || { while let Ok(Some((line, fds))) = ipc::read_line(&input) { if let Ok(v) = serde_json::from_str::<Value>(&line) { let answer = v["cmd"].as_str().unwrap_or(""); if answer == "accept" || answer == "decline" { let id = v.get("id").cloned().unwrap_or(Value::Null); let result = if !fds.is_empty() { Err("unexpected descriptors".into()) } else { writeln!(stdin, "{answer}").and_then(|_| stdin.flush()).map(|_| json!({})).map_err(|e|e.to_string()) }; reply(&input, &id, result); } } } }); }
    let started = std::time::Instant::now(); let mut result = String::from("failed"); let mut terminal = None; let mut offers: HashMap<u64, (Value, Instant)> = HashMap::new();
    for line in BufReader::new(child.stdout.take().unwrap()).lines() {
        let line = line.map_err(|e| e.to_string())?; let Ok(mut event) = serde_json::from_str::<Value>(&line) else { continue };
        if event["event"] == "result" { result = event["result"].as_str().unwrap_or("unknown").into(); }
        if event["event"] == "request" { if let Some(id) = event["transfer_id"].as_u64() { offers.insert(id, (event.clone(), Instant::now())); } }
        if event["event"] == "received" {
            let current = format!("{}-{}-{}", now(), std::process::id(), NEXT_ID.fetch_add(1, Ordering::Relaxed));
            let source = Path::new(&config.state_dir).join("in").join(&transfer);
            let dir = Path::new(&config.state_dir).join("in").join(&current);
            fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
            let (offer, receive_started) = event["transfer_id"].as_u64().and_then(|id| offers.remove(&id)).unwrap_or((Value::Null, started));
            let mut files = Vec::new(); let mut bytes = 0u64;
            if let Some(paths) = event["paths"].as_array() { for path in paths {
                let Some(path) = path.as_str() else { continue }; let path = Path::new(path);
                if path.parent() != Some(source.as_path()) { continue; }
                let meta = fs::symlink_metadata(path).map_err(|e|e.to_string())?; if !meta.is_file() { continue; }
                let name = file_name(&path.to_string_lossy());
                let uti = offer["offer"]["files"].as_array().and_then(|f| f.iter().find(|f| f["name"] == name)).and_then(|f|f["type"].as_str()).unwrap_or("public.data");
                let mime = owly_airdrop::proto::sender::uti_to_mime(uti);
                fs::rename(path, dir.join(&name)).map_err(|e|e.to_string())?;
                bytes += meta.len(); files.push(json!({"name":name,"size":meta.len(),"mime":mime}));
            } }
            fs::write(dir.join(".manifest.json"), serde_json::to_vec(&files).unwrap()).map_err(|e| e.to_string())?;
            let sel = selection.as_ref().unwrap(); let record = json!({"bytes":bytes,"duration":receive_started.elapsed().as_secs_f64(),"direction":"receive","peer":offer["from"],"mode":format!("{:?}",sel.mode).to_lowercase(),"freq":sel.frequency,"flags":sel.flags,"result":"success","tcp_retrans":null});
            if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(Path::new(&config.state_dir).join("transfers.jsonl")) { let _ = writeln!(f,"{record}"); }
            shared.lock().unwrap().transfers += 1;
            event = json!({"event":"received","transfer":current,"files":files}); result = "success".into();
        }
        if (command == "send" || command == "sendurl") && ["result", "failed"].contains(&event["event"].as_str().unwrap_or("")) { terminal = Some(event); continue; }
        if ipc::write_line(&sock, &event.to_string(), &[]).is_err() { let _ = child.kill(); break; }
    }
    if command == "receive" { let _ = sock.shutdown(std::net::Shutdown::Read); let _ = ipc::write_line(&sock, &json!({"event":"done"}).to_string(), &[]); }
    let status = child.wait().map_err(|e| e.to_string())?; if !status.success() && result != "success" { let _ = ipc::write_line(&sock, &json!({"event":"failed","reason":format!("owly exited: {status}")}).to_string(), &[]); }
    drop(cleanup);
    if command == "receive" { let _ = fs::remove_dir_all(Path::new(&config.state_dir).join("in").join(&transfer)); }
    let mut s = shared.lock().unwrap(); s.active.remove(&pid); if command != "receive" && command != "browse" { s.transfers += 1; }
    if command != "browse" && command != "receive" { let sel = selection.unwrap(); let record = json!({"bytes":total,"duration":started.elapsed().as_secs_f64(),"direction":if command == "receive" {"receive"} else {"send"},"peer":request["target"],"mode":format!("{:?}",sel.mode).to_lowercase(),"freq":sel.frequency,"flags":sel.flags,"result":result,"tcp_retrans":null}); if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(Path::new(&config.state_dir).join("transfers.jsonl")) { let _ = writeln!(f,"{record}"); } }
    drop(s); if let Some(event) = terminal { let _ = ipc::write_line(&sock, &event.to_string(), &[]); }
    Ok(())
}
fn admitted(uid: u32, gid: u32, groups: &[u32], config: &Config) -> bool {
    if uid == 0 { return true; }
    if uid == 2000 { return config.allow_shell; }
    config.allowed_uids.contains(&uid) || config.allowed_gids.iter().any(|g| *g == gid || groups.contains(g))
}
fn peer_allowed(sock: &UnixStream, config: &Config) -> bool {
    let Ok(peer) = nix::sys::socket::getsockopt(sock, nix::sys::socket::sockopt::PeerCredentials) else { return false };
    if peer.uid() == 0 || peer.uid() == 2000 || config.allowed_uids.contains(&peer.uid()) || config.allowed_gids.contains(&peer.gid()) {
        return admitted(peer.uid(), peer.gid(), &[], config);
    }
    // Supplementary groups straight from the socket: /proc is hidepid=invisible on
    // Android, so another uid's /proc/<pid>/status is not visible to this daemon.
    let Some(groups) = peer_groups(sock) else { return false };
    admitted(peer.uid(), peer.gid(), &groups, config)
}
fn peer_groups(sock: &UnixStream) -> Option<Vec<u32>> {
    use std::os::fd::AsRawFd; use nix::libc;
    const SO_PEERGROUPS: libc::c_int = 59; // Linux 4.13+, not exported by libc for Android
    let mut buf = vec![0 as libc::gid_t; 64];
    loop {
        let mut len = (buf.len() * std::mem::size_of::<libc::gid_t>()) as libc::socklen_t;
        // SAFETY: buf is a valid writable gid_t array of `len` bytes.
        let rc = unsafe { libc::getsockopt(sock.as_raw_fd(), libc::SOL_SOCKET, SO_PEERGROUPS, buf.as_mut_ptr().cast(), &mut len) };
        let n = len as usize / std::mem::size_of::<libc::gid_t>();
        if rc == 0 { buf.truncate(n); return Some(buf); }
        if std::io::Error::last_os_error().raw_os_error() == Some(libc::ERANGE) && n > buf.len() { buf.resize(n, 0); continue; }
        return None;
    }
}
struct ClientGuard { shared: Shared, id: u64 }
impl Drop for ClientGuard { fn drop(&mut self) { let mut s = self.shared.lock().unwrap(); s.clients -= 1; if s.leases.remove(&self.id) && s.leases.is_empty() { s.idle_since = Instant::now(); } } }
fn handle(sock: UnixStream, shared: Shared, client_id: u64) {
    let _guard = ClientGuard { shared: shared.clone(), id: client_id };
    let driver = read(Path::new("/sys/module/wlan_drv_gen4m_6878/parameters/awdl_version")).trim().parse::<u64>().ok();
    if ipc::write_line(&sock, &json!({"v":1,"event":"hello","daemon":env!("CARGO_PKG_VERSION"),"driver_awdl_version":driver}).to_string(), &[]).is_err() { return; }
    while let Ok(Some((line, fds))) = ipc::read_line(&sock) {
        let Ok(req) = serde_json::from_str::<Value>(&line) else { reply(&sock, &Value::Null, Err("invalid JSON".into())); continue; };
        let id = req.get("id").cloned().unwrap_or(Value::Null); let cmd = req["cmd"].as_str().unwrap_or("");
        if ["browse", "send", "sendurl", "receive"].contains(&cmd) {
            { let mut s = shared.lock().unwrap(); if s.selection.is_some() { s.leases.insert(client_id); } }
            if let Err(e) = stream(sock.try_clone().unwrap(), shared.clone(), req, fds) { let _ = ipc::write_line(&sock, &json!({"event":"failed","reason":e}).to_string(), &[]); } break;
        }
        let mut s = shared.lock().unwrap();
        if cmd != "fetch" && !fds.is_empty() { reply(&sock, &id, Err("unexpected descriptors".into())); continue; }
        let response: Result<Value,String> = (|| { match cmd {
            "start" => { let result = start(&mut s); if result.is_ok() { s.leases.insert(client_id); } result },
            "stop" => { stop(&mut s); Ok(json!({"status":"down"})) },
            "status" => Ok(json!({"status":if s.selection.is_some() {"up"} else {"down"}})),
            "cancel" => { for (pid, kind) in &s.active { if kind != "receive" && kind != "link-monitor" { let _ = nix::sys::signal::kill(nix::unistd::Pid::from_raw(*pid as i32), nix::sys::signal::Signal::SIGKILL); } } Ok(json!({})) },
            "stats" => { let sel = s.selection.as_ref(); let driver = read(Path::new("/sys/module/wlan_drv_gen4m_6878/parameters/awdl_stats")); let peers: Vec<String> = if sel.is_some() { Command::new(owly(&s.config)).args(["--socket", &peer(&s.config), "radio", "peers"]).output().ok().filter(|o|o.status.success()).map(|o|String::from_utf8_lossy(&o.stdout).lines().map(str::to_owned).collect()).unwrap_or_default() } else { Vec::new() }; let logs = read(&Path::new(&s.config.state_dir).join("transfers.jsonl")); let last = logs.lines().rev().find_map(|l|serde_json::from_str::<Value>(l).ok()); Ok(json!({"last_transfer":last,"mode":sel.map(|s| format!("{:?}", s.mode).to_lowercase()),"freq":sel.map(|s| s.frequency),"flags":sel.map(|s| s.flags),"peers":peers,"transfers":s.transfers,"driver":driver})) },
            "get" => { let key = req["key"].as_str().ok_or("missing key")?; let value = config_value(&s.config, key).ok_or("unknown key")?; Ok(json!({"key":key,"value":value})) },
            "set" => { if s.selection.is_some() { return Err("stop radio before changing configuration".into()); } let key = req["key"].as_str().ok_or("missing key")?; let value = req.get("value").ok_or("missing value")?; let mut overlay: toml::Value = toml::from_str(&s.runtime).map_err(|e| format!("override: {e}"))?; let tv = json_to_toml(value)?; let table = overlay.as_table_mut().ok_or("invalid override")?; table.insert(key.into(), tv); let text = toml::to_string(&overlay).map_err(|e| e.to_string())?; let new = parse_config(&s.defaults, &text)?; if config_value(&new,key).is_none() { return Err("unknown key".into()); } if req["persist"] == true { let mut disk: toml::Value = toml::from_str(&read(&s.override_path)).map_err(|e| format!("override: {e}"))?; disk.as_table_mut().ok_or("invalid override")?.insert(key.into(), json_to_toml(value)?); if let Some(p)=s.override_path.parent() { fs::create_dir_all(p).map_err(|e|e.to_string())?; } fs::write(&s.override_path,toml::to_string(&disk).map_err(|e|e.to_string())?).map_err(|e|e.to_string())?; } s.runtime = text; s.config = new; Ok(json!({"key":key,"value":value})) },
            "reload" => { if s.selection.is_some() { return Err("stop radio before reloading configuration".into()); } let runtime = read(&s.override_path); s.config = parse_config(&s.defaults, &runtime)?; s.runtime = runtime; Ok(json!({})) },
            "log" => { let level = req["level"].as_str().ok_or("missing level")?; if !["off","error","warn","info","debug","trace"].contains(&level) { return Err("invalid log level".into()); } s.log_level = level.to_string(); Ok(json!({"level":level})) },
            "fetch" => fetch(&s, &req, fds),
            "ack" => { let p = paths(&s,req["transfer"].as_str().ok_or("missing transfer")?)?; fs::remove_dir_all(p).map_err(|e|e.to_string())?; Ok(json!({})) },
            _ => Err("unknown command".into()),
        } })();
        if !matches!(&response, Ok(v) if v["_sent"] == true) { reply(&sock, &id, response); }
    }
}
fn fetch(s: &State, req: &Value, mut fds: Vec<OwnedFd>) -> Result<Value, String> {
    if fds.len() != 1 { return Err("fetch requires exactly one writable descriptor".into()); }
    let transfer = req["transfer"].as_str().ok_or("missing transfer")?;
    let index = req["index"].as_u64().ok_or("missing index")? as usize;
    let dir = paths(s, transfer)?;
    let manifest: Value = serde_json::from_slice(&fs::read(dir.join(".manifest.json")).map_err(|e|e.to_string())?).map_err(|e|e.to_string())?;
    let info = manifest.get(index).ok_or("index out of range")?;
    let name = info["name"].as_str().ok_or("invalid manifest")?;
    let mut input = File::open(dir.join(file_name(name))).map_err(|e|e.to_string())?;
    let mut output = File::from(fds.pop().unwrap());
    let count = std::io::copy(&mut input, &mut output).map_err(|e|e.to_string())?;
    if Some(count) != info["size"].as_u64() { return Err("staged file size changed".into()); }
    Ok(json!({"name":name,"size":count,"mime":info["mime"]}))
}
fn json_to_toml(v: &Value) -> Result<toml::Value,String> { match v { Value::String(s)=>Ok(toml::Value::String(s.clone())), Value::Bool(b)=>Ok(toml::Value::Boolean(*b)), Value::Number(n)=>n.as_i64().map(toml::Value::Integer).or_else(||n.as_f64().map(toml::Value::Float)).ok_or("invalid number".into()), _=>Err("expected scalar value".into()) } }
fn config_value(c: &Config, k: &str) -> Option<Value> { match k { "mode"=>Some(json!(format!("{:?}",c.mode).to_lowercase())), "standalone_freq"=>Some(json!(c.standalone_freq)), "awdl_mac"=>Some(json!(c.awdl_mac)), "socket"=>Some(json!(c.socket)), "state_dir"=>Some(json!(c.state_dir)), "idle_timeout_s"=>Some(json!(c.idle_timeout_s)), "allow_shell"=>Some(json!(c.allow_shell)), "max_clients"=>Some(json!(c.max_clients)), "quirks_path"=>Some(json!(c.quirks_path)), "station"|"allow_untested"|"reconnect_after"|"country"|"channels"|"aggregation"|"tx_rate"|"hostapd"|"tx_amsdu"|"tx_air_ahead_us"|"tx_air_overhead_us" => c.extra.get(k).and_then(|v|serde_json::to_value(v).ok()), _=>None } }
fn main() -> Result<(),Box<dyn std::error::Error>> {
    let mut signals = nix::sys::signal::SigSet::empty(); signals.add(nix::sys::signal::Signal::SIGTERM); signals.add(nix::sys::signal::Signal::SIGINT);
    signals.thread_block()?;
    let args: Vec<String> = std::env::args().collect();
    let defaults_path = args.windows(2).find(|a|a[0]=="--config").map(|a|a[1].as_str()).unwrap_or("/system_ext/etc/scoutdrop/radio.toml");
    let override_path = PathBuf::from(args.windows(2).find(|a|a[0]=="--override").map(|a|a[1].as_str()).unwrap_or("/data/misc/scoutdrop/override.toml"));
    let defaults = read(Path::new(defaults_path)); let runtime = read(&override_path); let config = parse_config(&defaults,&runtime).map_err(std::io::Error::other)?;
    fs::create_dir_all(Path::new(&config.state_dir).join("in"))?;
    use std::os::unix::fs::PermissionsExt; fs::set_permissions(&config.state_dir, fs::Permissions::from_mode(0o700))?;
    let listener = if let Ok(fd) = std::env::var("ANDROID_SOCKET_scoutdrop") { let fd: i32 = fd.parse()?; // SAFETY: Android init transfers ownership of this listening socket to the service.
        let l = unsafe { UnixListener::from_raw_fd(fd) };
        // init binds the socket but leaves listen() to the service.
        nix::sys::socket::listen(&l, nix::sys::socket::Backlog::new(8).map_err(std::io::Error::other)?)?;
        l
    } else { let path = Path::new(&config.socket); if let Ok(meta) = fs::symlink_metadata(path) {
        use std::os::unix::fs::FileTypeExt;
        if !meta.file_type().is_socket() { return Err("socket path exists and is not a socket".into()); }
        match UnixStream::connect(path) { Ok(_) => return Err("socket already in use".into()), Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => fs::remove_file(path)?, Err(e) => return Err(e.into()) }
    } UnixListener::bind(path)? };
    if let Ok(entries) = fs::read_dir(Path::new(&config.state_dir).join("in")) { for e in entries.flatten() { if !e.path().join(".manifest.json").is_file() || e.metadata().and_then(|m|m.modified()).ok().and_then(|t| t.elapsed().ok()).is_some_and(|d| d > Duration::from_secs(86400)) { let _ = fs::remove_dir_all(e.path()); } } }
    let _ = fs::remove_dir_all(Path::new(&config.state_dir).join("out"));
    RadioCtl { config: &config }.recover();
    let _ = fs::remove_file(peer(&config));
    let shared = Arc::new(Mutex::new(State { config, defaults, runtime, override_path, selection: None, daemon:None, radio:None, active:HashMap::new(), transfers:0, log_level:"warn".into(), leases:HashSet::new(), idle_since:Instant::now(), clients:0 }));
    let shutdown = shared.clone(); thread::spawn(move || { if signals.wait().is_ok() { stop(&mut shutdown.lock().unwrap()); std::process::exit(0); } });
    let events = shared.clone(); thread::spawn(move || loop {
        let child = { let s = events.lock().unwrap(); RadioCtl { config: &s.config }.monitor_links() };
        if let Ok(mut child) = child { let pid = child.id(); events.lock().unwrap().active.insert(pid, "link-monitor".into()); if let Some(out) = child.stdout.take() { for _ in BufReader::new(out).lines().map_while(Result::ok) { let s = events.lock().unwrap(); if s.selection.is_some() { let _ = RadioCtl { config: &s.config }.routes(); } } } let _ = child.wait(); events.lock().unwrap().active.remove(&pid); }
        thread::sleep(Duration::from_secs(5));
    });
    let watcher = shared.clone(); thread::spawn(move || loop { thread::sleep(Duration::from_secs(5)); let mut s = watcher.lock().unwrap(); if s.selection.is_some() && s.leases.is_empty() && s.idle_since.elapsed() >= Duration::from_secs(s.config.idle_timeout_s) { stop(&mut s); } else if s.selection.is_some() { let _ = RadioCtl { config:&s.config }.routes(); } });
    for stream in listener.incoming() { match stream { Ok(sock) => { let mut s = shared.lock().unwrap(); if s.clients >= s.config.max_clients || !peer_allowed(&sock, &s.config) { continue; } s.clients += 1; drop(s); let shared = shared.clone(); let id = NEXT_ID.fetch_add(1, Ordering::Relaxed); thread::spawn(move ||handle(sock,shared,id)); }, Err(e)=>{ eprintln!("accept: {e}"); thread::sleep(Duration::from_millis(200)); } } }
    stop(&mut shared.lock().unwrap()); Ok(())
}

#[cfg(test)]
mod integration_tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    fn test_state(root: &Path) -> State {
        let mut config = Config::default(); config.state_dir = root.display().to_string();
        State { config, defaults:String::new(), runtime:String::new(), override_path:root.join("override"), selection:None, daemon:None, radio:None, active:HashMap::new(), transfers:0, log_level:"warn".into(), leases:HashSet::new(), idle_since:Instant::now(), clients:0 }
    }
    #[test]
    fn admission_enforces_uid_shell_and_supplementary_groups() {
        let mut c = Config::default();
        assert!(admitted(0, 1, &[], &c));
        assert!(!admitted(2000, 5002, &[5002], &c));
        c.allow_shell = true; assert!(admitted(2000, 1, &[], &c));
        assert!(admitted(10123, 10123, &[4,5002], &c));
        assert!(admitted(10123, 5002, &[], &c));
        assert!(!admitted(10123, 10123, &[4], &c));
        c.allowed_uids.push(123); c.allowed_gids.push(456);
        assert!(admitted(123, 1, &[], &c)); assert!(admitted(124, 1, &[456], &c));
    }
    #[test]
    fn fetch_copies_to_writable_fd_and_preserves_manifest() {
        let tmp = tempfile::tempdir().unwrap(); let state = test_state(tmp.path());
        let dir = tmp.path().join("in/test-1"); fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("a.jpg"), b"image").unwrap();
        fs::write(dir.join(".manifest.json"), r#"[{"name":"a.jpg","size":5,"mime":"image/jpeg"}]"#).unwrap();
        let req = json!({"transfer":"test-1","index":0});
        let output = tmp.path().join("destination"); let fd: OwnedFd = File::create(&output).unwrap().into();
        assert_eq!(fetch(&state, &req, vec![fd]).unwrap()["mime"], "image/jpeg");
        assert_eq!(fs::read(output).unwrap(), b"image");
        assert!(fetch(&state, &req, vec![]).is_err());
        let fd: OwnedFd = File::open(dir.join("a.jpg")).unwrap().into();
        assert!(fetch(&state, &req, vec![fd]).is_err());
        assert!(dir.join("a.jpg").exists());
    }
    #[test]
    fn socket_fetch_uses_client_descriptor_and_returns_one_reply() {
        use std::os::fd::AsRawFd;
        let tmp = tempfile::tempdir().unwrap(); let mut state = test_state(tmp.path()); state.clients=1;
        let dir = tmp.path().join("in/transfer-1"); fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("x"), b"payload").unwrap(); fs::write(dir.join(".manifest.json"), r#"[{"name":"x","size":7,"mime":"text/plain"}]"#).unwrap();
        let state = Arc::new(Mutex::new(state)); let (client, server) = UnixStream::pair().unwrap();
        let task = thread::spawn(move || handle(server,state,1));
        ipc::read_line(&client).unwrap().unwrap(); let dst = tmp.path().join("dst"); let file = File::create(&dst).unwrap();
        ipc::write_line(&client, r#"{"id":7,"cmd":"fetch","transfer":"transfer-1","index":0}"#, &[file.as_raw_fd()]).unwrap();
        let (line, fds) = ipc::read_line(&client).unwrap().unwrap(); let v: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["id"],7); assert_eq!(v["ok"],true); assert_eq!(v["mime"],"text/plain"); assert!(fds.is_empty());
        assert_eq!(fs::read(dst).unwrap(),b"payload"); drop(client); task.join().unwrap();
    }
    #[test]
    fn receive_stages_multiple_transfers_with_metadata() {
        let tmp = tempfile::tempdir().unwrap();
        let tool = tmp.path().join("owly");
        let script = r##"#!/bin/sh
while [ "$1" != "--dir" ]; do shift; done
D="$2"
printf foo > "$D/one.jpg"
printf barz > "$D/two.png"
printf '%s\n' '{"event":"request","transfer_id":1,"from":"Alice","offer":{"files":[{"name":"one.jpg","type":"public.jpeg"}]}}'
printf '{"event":"received","transfer_id":1,"paths":["%s/one.jpg"]}\n' "$D"
printf '%s\n' '{"event":"request","transfer_id":2,"from":"Bob","offer":{"files":[{"name":"two.png","type":"public.png"}]}}'
printf '{"event":"received","transfer_id":2,"paths":["%s/two.png"]}\n' "$D"
"##;
        fs::write(&tool, script).unwrap(); fs::set_permissions(&tool,fs::Permissions::from_mode(0o755)).unwrap();
        let mut state = test_state(tmp.path()); state.config.paths.unknown.insert("owly".into(), toml::Value::String(tool.display().to_string()));
        state.selection = Some(Selection { mode:scoutdrop_core::Mode::Shared, frequency:5220, flags:1 });
        let state = Arc::new(Mutex::new(state)); let (client, server) = UnixStream::pair().unwrap();
        let task = thread::spawn(move || stream(server,state,json!({"cmd":"receive"}),vec![]));
        let mut received = Vec::new();
        while let Some((line,_)) = ipc::read_line(&client).unwrap() { let v:Value = serde_json::from_str(&line).unwrap(); if v["event"] == "received" { received.push(v.clone()); } if v["event"] == "done" { break; } }
        task.join().unwrap().unwrap(); assert_eq!(received.len(),2);
        assert_ne!(received[0]["transfer"],received[1]["transfer"]);
        assert_eq!(received[0]["files"][0]["mime"],"image/jpeg"); assert_eq!(received[1]["files"][0]["size"],4);
        let records:Vec<Value> = read(&tmp.path().join("transfers.jsonl")).lines().map(|l|serde_json::from_str(l).unwrap()).collect();
        assert_eq!(records.len(),2); assert_eq!(records[0]["peer"],"Alice"); assert_eq!(records[1]["bytes"],4);
    }
    #[test]
    fn send_descriptor_reaches_owly_and_is_recorded() {
        let tmp = tempfile::tempdir().unwrap();
        let tool = tmp.path().join("owly");
        let copied = tmp.path().join("copied");
        let script = format!("#!/bin/sh\nfor f in \"$@\"; do if [ -f \"$f\" ]; then cat \"$f\" > '{}'; fi; done\nprintf '%s\\n' '{{\"event\":\"result\",\"result\":\"success\"}}'\n", copied.display());
        fs::write(&tool, script).unwrap(); fs::set_permissions(&tool,fs::Permissions::from_mode(0o755)).unwrap();
        let mut config = Config::default(); config.state_dir = tmp.path().display().to_string();
        config.paths.unknown.insert("owly".into(), toml::Value::String(tool.display().to_string()));
        let state = Arc::new(Mutex::new(State { config, defaults:String::new(), runtime:String::new(), override_path:tmp.path().join("override"), selection:Some(Selection { mode:scoutdrop_core::Mode::Shared, frequency:5220, flags:1 }), daemon:None, radio:None, active:HashMap::new(), transfers:0, log_level:"warn".into(), leases:HashSet::new(), idle_since:Instant::now(), clients:0 }));
        let file = tmp.path().join("input"); fs::write(&file,b"payload").unwrap(); let fd:OwnedFd = File::open(&file).unwrap().into();
        let (client, server) = UnixStream::pair().unwrap(); let shared = state.clone();
        let task = thread::spawn(move || stream(server,shared,json!({"cmd":"send","target":"test","files":[{"name":"photo.jpg","size":7,"mime":"image/jpeg"}]}),vec![fd]));
        let (line, _) = ipc::read_line(&client).unwrap().unwrap(); assert_eq!(serde_json::from_str::<Value>(&line).unwrap()["result"], "success");
        task.join().unwrap().unwrap(); assert_eq!(fs::read(copied).unwrap(), b"payload");
        let record: Value = serde_json::from_str(read(&tmp.path().join("transfers.jsonl")).trim()).unwrap(); assert_eq!(record["bytes"], 7); assert_eq!(record["result"], "success");
    }
}
