mod ipc;
mod radio_ctl;
use radio_ctl::RadioCtl;
use scoutdrop_core::{Config, Selection, parse_config};
use serde_json::{json, Value};
use std::{collections::HashMap, fs::{self, File, OpenOptions}, io::{BufRead, BufReader, Write}, os::fd::{AsRawFd, FromRawFd, OwnedFd}, os::unix::net::{UnixListener, UnixStream}, path::{Path, PathBuf}, process::{Child, Command, Stdio}, sync::{Arc, Mutex, atomic::{AtomicU64, Ordering}}, thread, time::{Duration, SystemTime, UNIX_EPOCH}};

struct State { config: Config, defaults: String, runtime: String, override_path: PathBuf, selection: Option<Selection>, daemon: Option<Child>, radio: Option<Child>, active: HashMap<u32, String>, transfers: u64, log_level: String }
type Shared = Arc<Mutex<State>>;
fn read(path: &Path) -> String { fs::read_to_string(path).unwrap_or_default() }
static NEXT_ID: AtomicU64 = AtomicU64::new(1);
fn now() -> u64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() }
fn safe_id(s: &str) -> bool { !s.is_empty() && s.len() < 100 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') }
fn file_name(s: &str) -> String { Path::new(s).file_name().and_then(|x| x.to_str()).filter(|x| !x.is_empty() && *x != "." && *x != "..").unwrap_or("file").to_string() }
fn reply(sock: &UnixStream, id: &Value, result: Result<Value, String>) { let mut v = match result { Ok(mut v) => { v["ok"] = json!(true); v }, Err(e) => json!({"ok":false,"error":e}) }; if !id.is_null() { v["id"] = id.clone(); } let _ = ipc::write_line(sock, &v.to_string(), &[]); }
fn owly(config: &Config) -> String { config.paths.unknown.get("owly").and_then(|v| v.as_str()).unwrap_or("/vendor/bin/scoutdrop/owly").into() }
fn owlyd(config: &Config) -> String { config.paths.unknown.get("owlyd").and_then(|v| v.as_str()).unwrap_or("/vendor/bin/scoutdrop/owlyd").into() }
fn peer(config: &Config) -> String { format!("{}/owly.sock", config.state_dir) }
fn terminate(child: &mut Option<Child>) { if let Some(mut child) = child.take() { let _ = child.kill(); let _ = child.wait(); } }
fn stop(s: &mut State) {
    for pid in s.active.keys() { let _ = nix::sys::signal::kill(nix::unistd::Pid::from_raw(*pid as i32), nix::sys::signal::Signal::SIGKILL); }
    terminate(&mut s.radio); terminate(&mut s.daemon);
    RadioCtl { config: &s.config }.stop(s.selection.as_ref()); s.selection = None;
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
        s.daemon = Some(Command::new(owlyd(&s.config)).env("RUST_LOG", &s.log_level).env("SCOUTDROP_OWLY_CONFIG", &owly_config).args(["--socket", &sock]).stdin(Stdio::null()).spawn().map_err(|e| format!("owlyd: {e}"))?);
        for _ in 0..50 { if Path::new(&sock).exists() { break; } if s.daemon.as_mut().unwrap().try_wait().map_err(|e| e.to_string())?.is_some() { return Err("owlyd exited".into()); } thread::sleep(Duration::from_millis(100)); }
        if !Path::new(&sock).exists() { return Err("owlyd socket timeout".into()); }
        s.radio = Some(Command::new(owly(&s.config)).env("RUST_LOG", &s.log_level).env("SCOUTDROP_OWLY_CONFIG", &owly_config).args(["--socket", &sock, "radio", "up"]).stdin(Stdio::null()).spawn().map_err(|e| format!("owly radio: {e}"))?);
        for _ in 0..200 { if Path::new("/sys/class/net/awdl0").exists() { return Ok(json!({"status":"up"})); } if s.radio.as_mut().unwrap().try_wait().map_err(|e| e.to_string())?.is_some() { return Err("owly radio exited".into()); } thread::sleep(Duration::from_millis(100)); }
        Err("awdl0 did not appear".into())
    })();
    if result.is_err() { stop(s); } result
}
struct Cleanup(PathBuf);
impl Drop for Cleanup { fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); } }
fn paths(s: &State, transfer: &str) -> Result<PathBuf, String> { if !safe_id(transfer) { return Err("invalid transfer id".into()); } Ok(Path::new(&s.config.state_dir).join("in").join(transfer)) }
fn stream(sock: UnixStream, shared: Shared, request: Value, fds: Vec<OwnedFd>) -> Result<(), String> {
    let command = request["cmd"].as_str().unwrap_or("");
    let (config, selection, log_level) = { let s = shared.lock().unwrap(); (s.config.clone(), s.selection.clone(), s.log_level.clone()) };
    if selection.is_none() { return Err("radio is not running".into()); }
    let transfer = format!("{}-{}-{}", now(), std::process::id(), NEXT_ID.fetch_add(1, Ordering::Relaxed));
    let mut child_cmd = Command::new(owly(&config)); child_cmd.env("SCOUTDROP_OWLY_CONFIG", Path::new(&config.state_dir).join("owly-radio.toml")).env("RUST_LOG", log_level); child_cmd.args(["--socket", &peer(&config)]);
    let mut cleanup = None; let mut total = 0u64;
    match command {
        "browse" => { child_cmd.args(["browse", "--json", "--no-ble", "--seconds", &request["seconds"].as_u64().unwrap_or(15).to_string()]); }
        "receive" => { let dir = Path::new(&config.state_dir).join("in").join(&transfer); fs::create_dir_all(&dir).map_err(|e| e.to_string())?; child_cmd.args(["receive", "--json", "--name", request["name"].as_str().unwrap_or("Scout"), "--dir", dir.to_str().ok_or("bad state path")?]); }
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
                    let mut output = File::create(&p).map_err(|e| e.to_string())?; std::io::copy(&mut input, &mut output).map_err(|e| e.to_string())?; child_cmd.arg(p);
                }
            }
        }
        _ => return Err("unknown stream command".into())
    }
    let mut child = child_cmd.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().map_err(|e| e.to_string())?;
    let pid = child.id(); shared.lock().unwrap().active.insert(pid, command.into());
    let mut stdin = child.stdin.take().unwrap();
    if command == "receive" { let input = sock.try_clone().map_err(|e| e.to_string())?; thread::spawn(move || { while let Ok(Some((line, _))) = ipc::read_line(&input) { if let Ok(v) = serde_json::from_str::<Value>(&line) { let answer = v["cmd"].as_str().unwrap_or(""); if answer == "accept" || answer == "decline" { let _ = writeln!(stdin, "{answer}"); let _ = stdin.flush(); } } } }); }
    let started = std::time::Instant::now(); let mut result = String::from("failed"); let mut terminal = None;
    for line in BufReader::new(child.stdout.take().unwrap()).lines() {
        let line = line.map_err(|e| e.to_string())?; let Ok(mut event) = serde_json::from_str::<Value>(&line) else { continue };
        if event["event"] == "result" { result = event["result"].as_str().unwrap_or("unknown").into(); }
        if event["event"] == "received" {
            let mut files = Vec::new();
            if let Some(paths) = event["paths"].as_array() { for path in paths { if let Some(path) = path.as_str() { if Path::new(path).parent() == Some(Path::new(&config.state_dir).join("in").join(&transfer).as_path()) { if let Ok(m) = fs::symlink_metadata(path) { if m.is_file() { files.push(json!({"name":file_name(path),"size":m.len(),"mime":"application/octet-stream"})); } } } } } }
            let dir = Path::new(&config.state_dir).join("in").join(&transfer);
            fs::write(dir.join(".manifest.json"), serde_json::to_vec(&files).unwrap()).map_err(|e| e.to_string())?;
            event = json!({"event":"received","transfer":transfer,"files":files}); result = "success".into();
        }
        if (command == "send" || command == "sendurl") && ["result", "failed"].contains(&event["event"].as_str().unwrap_or("")) { terminal = Some(event); continue; }
        if ipc::write_line(&sock, &event.to_string(), &[]).is_err() { let _ = child.kill(); break; }
        if event["event"] == "received" { let _ = ipc::write_line(&sock, &json!({"event":"done"}).to_string(), &[]); let _ = child.kill(); break; }
    }
    if command == "receive" { let _ = sock.shutdown(std::net::Shutdown::Read); }
    let status = child.wait().map_err(|e| e.to_string())?; if !status.success() && result != "success" { let _ = ipc::write_line(&sock, &json!({"event":"failed","reason":format!("owly exited: {status}")}).to_string(), &[]); }
    drop(cleanup);
    let mut s = shared.lock().unwrap(); s.active.remove(&pid); s.transfers += 1;
    if command != "browse" { let sel = selection.unwrap(); let record = json!({"bytes":total,"duration":started.elapsed().as_secs_f64(),"direction":if command == "receive" {"receive"} else {"send"},"peer":request["target"],"mode":format!("{:?}",sel.mode).to_lowercase(),"freq":sel.frequency,"flags":sel.flags,"result":result,"tcp_retrans":null}); if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(Path::new(&config.state_dir).join("transfers.jsonl")) { let _ = writeln!(f,"{record}"); } }
    drop(s); if let Some(event) = terminal { let _ = ipc::write_line(&sock, &event.to_string(), &[]); }
    Ok(())
}
fn handle(sock: UnixStream, shared: Shared) {
    let driver = read(Path::new("/sys/module/wlan_drv_gen4m_6878/parameters/awdl_version")).trim().parse::<u64>().ok();
    if ipc::write_line(&sock, &json!({"v":1,"event":"hello","daemon":env!("CARGO_PKG_VERSION"),"driver_awdl_version":driver}).to_string(), &[]).is_err() { return; }
    while let Ok(Some((line, fds))) = ipc::read_line(&sock) {
        let Ok(req) = serde_json::from_str::<Value>(&line) else { reply(&sock, &Value::Null, Err("invalid JSON".into())); continue; };
        let id = req.get("id").cloned().unwrap_or(Value::Null); let cmd = req["cmd"].as_str().unwrap_or("");
        if ["browse", "send", "sendurl", "receive"].contains(&cmd) {
            if let Err(e) = stream(sock.try_clone().unwrap(), shared.clone(), req, fds) { let _ = ipc::write_line(&sock, &json!({"event":"failed","reason":e}).to_string(), &[]); } break;
        }
        let mut s = shared.lock().unwrap();
        let response: Result<Value,String> = (|| { match cmd {
            "start" => start(&mut s),
            "stop" => { stop(&mut s); Ok(json!({"status":"down"})) },
            "status" => Ok(json!({"status":if s.selection.is_some() {"up"} else {"down"}})),
            "cancel" => { for (pid, kind) in &s.active { if kind != "receive" && kind != "link-monitor" { let _ = nix::sys::signal::kill(nix::unistd::Pid::from_raw(*pid as i32), nix::sys::signal::Signal::SIGKILL); } } Ok(json!({})) },
            "stats" => { let sel = s.selection.as_ref(); let driver = read(Path::new("/sys/module/wlan_drv_gen4m_6878/parameters/awdl_stats")); let peers: Vec<String> = if sel.is_some() { Command::new(owly(&s.config)).args(["--socket", &peer(&s.config), "radio", "peers"]).output().ok().filter(|o|o.status.success()).map(|o|String::from_utf8_lossy(&o.stdout).lines().map(str::to_owned).collect()).unwrap_or_default() } else { Vec::new() }; let logs = read(&Path::new(&s.config.state_dir).join("transfers.jsonl")); let last = logs.lines().rev().find_map(|l|serde_json::from_str::<Value>(l).ok()); Ok(json!({"last_transfer":last,"mode":sel.map(|s| format!("{:?}", s.mode).to_lowercase()),"freq":sel.map(|s| s.frequency),"flags":sel.map(|s| s.flags),"peers":peers,"transfers":s.transfers,"driver":driver})) },
            "get" => { let key = req["key"].as_str().ok_or("missing key")?; let value = config_value(&s.config, key).ok_or("unknown key")?; Ok(json!({"key":key,"value":value})) },
            "set" => { if s.selection.is_some() { return Err("stop radio before changing configuration".into()); } let key = req["key"].as_str().ok_or("missing key")?; let value = req.get("value").ok_or("missing value")?; let mut overlay: toml::Value = toml::from_str(&s.runtime).map_err(|e| format!("override: {e}"))?; let tv = json_to_toml(value)?; let table = overlay.as_table_mut().ok_or("invalid override")?; table.insert(key.into(), tv); let text = toml::to_string(&overlay).map_err(|e| e.to_string())?; let new = parse_config(&s.defaults, &text)?; if config_value(&new,key).is_none() { return Err("unknown key".into()); } if req["persist"] == true { let mut disk: toml::Value = toml::from_str(&read(&s.override_path)).map_err(|e| format!("override: {e}"))?; disk.as_table_mut().ok_or("invalid override")?.insert(key.into(), json_to_toml(value)?); if let Some(p)=s.override_path.parent() { fs::create_dir_all(p).map_err(|e|e.to_string())?; } fs::write(&s.override_path,toml::to_string(&disk).map_err(|e|e.to_string())?).map_err(|e|e.to_string())?; } s.runtime = text; s.config = new; Ok(json!({"key":key,"value":value})) },
            "reload" => { if s.selection.is_some() { return Err("stop radio before reloading configuration".into()); } let runtime = read(&s.override_path); s.config = parse_config(&s.defaults, &runtime)?; s.runtime = runtime; Ok(json!({})) },
            "log" => { let level = req["level"].as_str().ok_or("missing level")?; if !["off","error","warn","info","debug","trace"].contains(&level) { return Err("invalid log level".into()); } s.log_level = level.to_string(); Ok(json!({"level":level})) },
            "fetch" => { let transfer = req["transfer"].as_str().ok_or("missing transfer")?; let index = req["index"].as_u64().ok_or("missing index")? as usize; let dir = paths(&s, transfer)?; let manifest: Value = serde_json::from_slice(&fs::read(dir.join(".manifest.json")).map_err(|e|e.to_string())?).map_err(|e|e.to_string())?; let info = manifest.get(index).ok_or("index out of range")?; let name = info["name"].as_str().ok_or("invalid manifest")?; let f = File::open(dir.join(file_name(name))).map_err(|e|e.to_string())?; let event = json!({"event":"file","transfer":transfer,"index":index,"name":name,"size":info["size"],"mime":info["mime"]}); ipc::write_line(&sock, &event.to_string(), &[f.as_raw_fd()]).map_err(|e|e.to_string())?; return Ok(json!({"_sent":true})); },
            "ack" => { let p = paths(&s,req["transfer"].as_str().ok_or("missing transfer")?)?; fs::remove_dir_all(p).map_err(|e|e.to_string())?; Ok(json!({})) },
            _ => Err("unknown command".into()),
        } })();
        if !matches!(&response, Ok(v) if v["_sent"] == true) { reply(&sock, &id, response); }
    }
}
fn json_to_toml(v: &Value) -> Result<toml::Value,String> { match v { Value::String(s)=>Ok(toml::Value::String(s.clone())), Value::Bool(b)=>Ok(toml::Value::Boolean(*b)), Value::Number(n)=>n.as_i64().map(toml::Value::Integer).or_else(||n.as_f64().map(toml::Value::Float)).ok_or("invalid number".into()), _=>Err("expected scalar value".into()) } }
fn config_value(c: &Config, k: &str) -> Option<Value> { match k { "mode"=>Some(json!(format!("{:?}",c.mode).to_lowercase())), "standalone_freq"=>Some(json!(c.standalone_freq)), "awdl_mac"=>Some(json!(c.awdl_mac)), "socket"=>Some(json!(c.socket)), "state_dir"=>Some(json!(c.state_dir)), "station"|"allow_untested"|"reconnect_after"|"country"|"channels"|"aggregation"|"tx_rate"|"hostapd"|"tx_amsdu"|"tx_air_ahead_us"|"tx_air_overhead_us" => c.extra.get(k).and_then(|v|serde_json::to_value(v).ok()), _=>None } }
fn main() -> Result<(),Box<dyn std::error::Error>> {
    let mut signals = nix::sys::signal::SigSet::empty(); signals.add(nix::sys::signal::Signal::SIGTERM); signals.add(nix::sys::signal::Signal::SIGINT);
    signals.thread_block()?;
    let args: Vec<String> = std::env::args().collect();
    let defaults_path = args.windows(2).find(|a|a[0]=="--config").map(|a|a[1].as_str()).unwrap_or("/vendor/etc/scoutdrop/radio.toml");
    let override_path = PathBuf::from(args.windows(2).find(|a|a[0]=="--override").map(|a|a[1].as_str()).unwrap_or("/data/vendor/scoutdrop/radio.toml"));
    let defaults = read(Path::new(defaults_path)); let runtime = read(&override_path); let config = parse_config(&defaults,&runtime).map_err(std::io::Error::other)?;
    fs::create_dir_all(Path::new(&config.state_dir).join("in"))?;
    use std::os::unix::fs::PermissionsExt; fs::set_permissions(&config.state_dir, fs::Permissions::from_mode(0o700))?;
    if let Ok(entries) = fs::read_dir(Path::new(&config.state_dir).join("in")) { for e in entries.flatten() { if e.metadata().and_then(|m|m.modified()).ok().and_then(|t| t.elapsed().ok()).is_some_and(|d| d > Duration::from_secs(86400)) { let _ = fs::remove_dir_all(e.path()); } } }
    let listener = if let Ok(fd) = std::env::var("ANDROID_SOCKET_scoutdrop") { let fd: i32 = fd.parse()?; // SAFETY: Android init transfers ownership of this listening socket to the service.
        unsafe { UnixListener::from_raw_fd(fd) }
    } else { UnixListener::bind(&config.socket)? };
    let shared = Arc::new(Mutex::new(State { config, defaults, runtime, override_path, selection: None, daemon:None, radio:None, active:HashMap::new(), transfers:0, log_level:"warn".into() }));
    let shutdown = shared.clone(); thread::spawn(move || { if signals.wait().is_ok() { stop(&mut shutdown.lock().unwrap()); std::process::exit(0); } });
    let events = shared.clone(); thread::spawn(move || loop {
        let child = { let s = events.lock().unwrap(); RadioCtl { config: &s.config }.monitor_links() };
        if let Ok(mut child) = child { let pid = child.id(); events.lock().unwrap().active.insert(pid, "link-monitor".into()); if let Some(out) = child.stdout.take() { for _ in BufReader::new(out).lines().map_while(Result::ok) { let s = events.lock().unwrap(); if s.selection.is_some() { let _ = RadioCtl { config: &s.config }.routes(); } } } let _ = child.wait(); events.lock().unwrap().active.remove(&pid); }
        thread::sleep(Duration::from_secs(5));
    });
    let watcher = shared.clone(); thread::spawn(move || loop { thread::sleep(Duration::from_secs(5)); let s = watcher.lock().unwrap(); if s.selection.is_some() { let _ = RadioCtl { config:&s.config }.routes(); } });
    for stream in listener.incoming() { match stream { Ok(sock) => { let shared = shared.clone(); thread::spawn(move ||handle(sock,shared)); }, Err(e)=>eprintln!("accept: {e}") } }
    stop(&mut shared.lock().unwrap()); Ok(())
}

#[cfg(test)]
mod integration_tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    #[test]
    fn send_descriptor_reaches_owly_and_is_recorded() {
        let tmp = tempfile::tempdir().unwrap();
        let tool = tmp.path().join("owly");
        let copied = tmp.path().join("copied");
        let script = format!("#!/bin/sh\nfor f in \"$@\"; do if [ -f \"$f\" ]; then cat \"$f\" > '{}'; fi; done\nprintf '%s\\n' '{{\"event\":\"result\",\"result\":\"success\"}}'\n", copied.display());
        fs::write(&tool, script).unwrap(); fs::set_permissions(&tool,fs::Permissions::from_mode(0o755)).unwrap();
        let mut config = Config::default(); config.state_dir = tmp.path().display().to_string();
        config.paths.unknown.insert("owly".into(), toml::Value::String(tool.display().to_string()));
        let state = Arc::new(Mutex::new(State { config, defaults:String::new(), runtime:String::new(), override_path:tmp.path().join("override"), selection:Some(Selection { mode:scoutdrop_core::Mode::Shared, frequency:5220, flags:1 }), daemon:None, radio:None, active:HashMap::new(), transfers:0, log_level:"warn".into() }));
        let file = tmp.path().join("input"); fs::write(&file,b"payload").unwrap(); let fd:OwnedFd = File::open(&file).unwrap().into();
        let (client, server) = UnixStream::pair().unwrap(); let shared = state.clone();
        let task = thread::spawn(move || stream(server,shared,json!({"cmd":"send","target":"test","files":[{"name":"photo.jpg","size":7,"mime":"image/jpeg"}]}),vec![fd]));
        let (line, _) = ipc::read_line(&client).unwrap().unwrap(); assert_eq!(serde_json::from_str::<Value>(&line).unwrap()["result"], "success");
        task.join().unwrap().unwrap(); assert_eq!(fs::read(copied).unwrap(), b"payload");
        let record: Value = serde_json::from_str(read(&tmp.path().join("transfers.jsonl")).trim()).unwrap(); assert_eq!(record["bytes"], 7); assert_eq!(record["result"], "success");
    }
}
