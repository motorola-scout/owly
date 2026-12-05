#[path = "../ipc.rs"] mod ipc;
use serde_json::{json,Value};
use std::{fs::{self,File}, io::{self,BufRead,Write}, os::fd::AsRawFd, os::unix::net::UnixStream, path::Path};
fn main() -> Result<(),Box<dyn std::error::Error>> {
    let mut args:Vec<String> = std::env::args().skip(1).collect();
    let socket = if args.first().is_some_and(|x|x=="--socket") && args.len()>=2 { args.remove(0); args.remove(0) } else { "/dev/socket/scoutdrop".into() };
    if args.is_empty() { return Err("usage: scoutdrop [--socket PATH] COMMAND [ARGS]".into()); }
    let cmd=args.remove(0); let mut opened=Vec::new();
    if cmd == "bench" { return bench(&socket, &args); }
    let arg = |i:usize| args.get(i).map(String::as_str).ok_or("missing argument");
    let request = match cmd.as_str() {
        "start"|"stop"|"status"|"cancel"|"reload"|"stats" => json!({"cmd":cmd}),
        "browse"=>json!({"cmd":cmd,"seconds":args.first().and_then(|s|s.parse::<u64>().ok()).unwrap_or(15)}),
        "receive"=>json!({"cmd":cmd,"name":args.first().map(String::as_str).unwrap_or("Scout")}),
        "send"=> { let target=arg(0)?; let mut files=Vec::new(); for path in &args[1..] { let f=File::open(path)?; let metadata=f.metadata()?; if !metadata.is_file() { return Err("send requires regular files".into()); } files.push(json!({"name":Path::new(path).file_name().and_then(|s|s.to_str()).ok_or("invalid file name")?,"size":metadata.len(),"mime":"application/octet-stream"})); opened.push(f); } if files.is_empty() {return Err("no files".into());} json!({"cmd":cmd,"target":target,"files":files}) },
        "sendurl"=>json!({"cmd":cmd,"target":arg(0)?,"url":arg(1)?}),
        "get"=>json!({"cmd":cmd,"key":arg(0)?}),
        "set"=> { let value=arg(1)?; let v=serde_json::from_str::<Value>(value).unwrap_or(json!(value)); json!({"cmd":cmd,"key":arg(0)?,"value":v,"persist":args.iter().any(|x|x=="--persist")}) },
        "log"=>json!({"cmd":cmd,"level":arg(0)?}),
        "fetch"=>json!({"cmd":cmd,"transfer":arg(0)?,"index":arg(1)?.parse::<usize>()?}),
        "ack"=>json!({"cmd":cmd,"transfer":arg(0)?}),
        _=>return Err("unknown command".into())
    };
    let sock=UnixStream::connect(socket)?; let (hello,_)=ipc::read_line(&sock)?.ok_or("no hello")?; eprintln!("{hello}");
    ipc::write_line(&sock,&request.to_string(),&opened.iter().map(AsRawFd::as_raw_fd).collect::<Vec<_>>())?;
    if cmd=="receive" { let s=sock.try_clone()?; std::thread::spawn(move || { for line in io::stdin().lock().lines().map_while(Result::ok) { let line=line.trim(); if line=="accept" || line=="decline" { let _=ipc::write_line(&s,&json!({"cmd":line}).to_string(),&[]); } } }); }
    while let Some((line,mut fds))=ipc::read_line(&sock)? { println!("{line}"); io::stdout().flush()?; let v:Value=serde_json::from_str(&line)?; if cmd=="fetch" { let dir=arg(2)?; fs::create_dir_all(dir)?; let name=Path::new(v["name"].as_str().ok_or("missing name")?).file_name().ok_or("invalid name")?; let fd=fds.pop().ok_or("missing fd")?; let mut input=File::from(fd); let mut output=File::create(Path::new(dir).join(name))?; io::copy(&mut input,&mut output)?; break; } if v.get("ok").is_some() || ["done","result","failed"].contains(&v["event"].as_str().unwrap_or("")) { break; } }
    Ok(())
}

fn bench(socket: &str, args: &[String]) -> Result<(),Box<dyn std::error::Error>> {
    let option = |name: &str| args.windows(2).find(|w|w[0] == name).map(|w|w[1].as_str());
    let target = option("--to").ok_or("missing --to")?; let file = option("--file").ok_or("missing --file")?;
    let runs: usize = option("--runs").unwrap_or("1").parse()?;
    let variations: Vec<(&str, &str)> = if let Some(v) = option("--vary") { let (k,values)=v.split_once('=').ok_or("--vary expects key=v1,v2")?; values.split(',').map(|v|(k,v)).collect() } else { vec![("", "")] };
    let exe=std::env::current_exe()?; println!("setting\trun\tbytes\tduration_s\tresult\ttcp_retrans");
    for (key,value) in variations { if !key.is_empty() { for argv in [vec!["stop"],vec!["set",key,value],vec!["start"]] { let result=std::process::Command::new(&exe).args(["--socket",socket]).args(argv).output()?; if !result.status.success() || String::from_utf8_lossy(&result.stdout).contains("\"ok\":false") { return Err(format!("setting {key}: {}",String::from_utf8_lossy(&result.stdout)).into()); } } }
        for run in 1..=runs { let output=std::process::Command::new(&exe).args(["--socket",socket,"send",target,file]).output()?; if !output.status.success() { return Err("send failed".into()); } let stats=std::process::Command::new(&exe).args(["--socket",socket,"stats"]).output()?; let v:Value=serde_json::from_slice(&stats.stdout)?; let r=&v["last_transfer"]; println!("{}={}\t{}\t{}\t{}\t{}\t{}",key,value,run,r["bytes"],r["duration"],r["result"],r["tcp_retrans"]); }
    } Ok(())
}
