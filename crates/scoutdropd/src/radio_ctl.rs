//! The only module which invokes the platform radio utilities.
use scoutdrop_core::{Config, Mode, RadioProbe, Selection, probe_selection};
use std::process::Command;
use std::thread::sleep;
use std::time::Duration;

pub struct RadioCtl<'a> { pub config: &'a Config }
impl RadioCtl<'_> {
    fn run(&self, program: &str, args: &[&str]) -> Result<String, String> {
        let out = Command::new(program).args(args).output().map_err(|e| format!("{program}: {e}"))?;
        if !out.status.success() { return Err(format!("{program} {}: {}", args.join(" "), String::from_utf8_lossy(&out.stderr).trim())); }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }
    fn ip(&self, args: &[&str]) -> Result<String, String> { self.run(&self.config.paths.ip, args) }
    fn iw(&self, args: &[&str]) -> Result<String, String> { self.run(&self.config.paths.iw, args) }
    fn ctl(&self, dev: &str, frequency: u32, flags: u8) -> Result<String, String> { self.run(&self.config.paths.awdl_probe, &["ctl", dev, &frequency.to_string(), &flags.to_string()]) }
    pub fn start(&self) -> Result<Selection, String> {
        self.ip(&["link", "show", "wlan0"])?;
        let selection = probe_selection(self, self.config.mode, self.config.standalone_freq)?;
        // Once interface mutation begins, every error goes through the same teardown.
        if let Err(e) = self.configure(&selection) { self.stop(Some(&selection)); return Err(e); }
        Ok(selection)
    }
    fn configure(&self, s: &Selection) -> Result<(), String> {
        let mac = &self.config.awdl_mac;
        if mac.split(':').count() != 6 || !mac.split(':').all(|p| p.len() == 2 && u8::from_str_radix(p, 16).is_ok()) { return Err("invalid awdl_mac".into()); }
        self.ip(&["link", "set", "p2p0", "down"])?;
        self.ip(&["link", "set", "p2p0", "address", mac])?;
        if s.mode == Mode::Go { self.iw(&["dev", "p2p0", "set", "type", "__p2pgo"])?; }
        self.ip(&["link", "set", "p2p0", "up"])?;
        if s.mode == Mode::Go {
            let m = mac.replace(':', "");
            let beacon = format!("80000000ffffffffffff{m}{m}000000000000000000006400010000094449524543542d617701088c129824b048606c");
            self.iw(&["dev", "p2p0", "ap", "start", "DIRECT-aw", &s.frequency.to_string(), "20", "100", "2", "head", &beacon])?;
        }
        self.ctl(if s.mode == Mode::Go { "p2p0" } else { "wlan0" }, s.frequency, s.flags)?;
        sleep(Duration::from_secs(1));
        self.ip(&["link", "set", "awdlmon0", "down"])?;
        self.ip(&["link", "set", "awdlmon0", "address", mac])?;
        self.ip(&["link", "set", "awdlmon0", "up"])?;
        Ok(())
    }
    pub fn monitor_links(&self) -> std::io::Result<std::process::Child> { Command::new(&self.config.paths.ip).args(["monitor", "link"]).stdout(std::process::Stdio::piped()).spawn() }
    pub fn routes(&self) -> Result<(), String> {
        self.ip(&["-6", "route", "replace", "fe80::/64", "dev", "awdl0", "table", "97"])?;
        // Check first: repeatedly adding rules creates duplicates.
        let rules = self.ip(&["-6", "rule", "show"])?;
        // Android's rt_tables names table 97 "local_network", so `ip rule show`
        // prints the name, not the number.
        let has = |prio: &str, dir: &str| rules.lines().any(|l| l.starts_with(prio) && l.contains(dir) && (l.contains("lookup 97") || l.contains("lookup local_network")));
        if !has("999:", "oif awdl0") { self.ip(&["-6", "rule", "add", "oif", "awdl0", "lookup", "97", "prio", "999"])?; }
        if !has("998:", "iif awdl0") { self.ip(&["-6", "rule", "add", "iif", "awdl0", "lookup", "97", "prio", "998"])?; }
        Ok(())
    }
    /// Undo a radio left up by a previous daemon that died or was restarted without stopping
    /// it: p2p0 still a GO and AWDL hooks still on, which makes every later start fail.
    pub fn recover(&self) {
        let go = self.iw(&["dev", "p2p0", "info"]).map(|i| i.lines().any(|l| matches!(l.trim(), "type AP" | "type P2P-GO"))).unwrap_or(false);
        if !go && !std::path::Path::new("/sys/class/net/awdlmon0").exists() { return; }
        let mode = if go { Mode::Go } else { Mode::Shared };
        self.stop(Some(&Selection { mode, frequency: 0, flags: 0 }));
    }
    pub fn stop(&self, s: Option<&Selection>) {
        if let Some(s) = s {
            // freq 0 with a zero flags byte is the driver's explicit "off": it
            // clears the AWDL hooks and removes awdlmon0.
            let _ = self.ctl(if s.mode == Mode::Go { "p2p0" } else { "wlan0" }, 0, 0);
            if s.mode == Mode::Go {
                let _ = self.iw(&["dev", "p2p0", "ap", "stop"]);
                let _ = self.ip(&["link", "set", "p2p0", "down"]);
                let _ = self.iw(&["dev", "p2p0", "set", "type", "__p2pcl"]);
                let _ = self.ip(&["link", "set", "p2p0", "up"]);
            }
        }
        let _ = self.ip(&["-6", "rule", "del", "oif", "awdl0", "lookup", "97", "prio", "999"]);
        let _ = self.ip(&["-6", "rule", "del", "iif", "awdl0", "lookup", "97", "prio", "998"]);
        let _ = self.ip(&["-6", "route", "del", "fe80::/64", "dev", "awdl0", "table", "97"]);
    }
}
impl RadioProbe for RadioCtl<'_> {
    fn associated_frequency(&self) -> Result<Option<u32>, String> {
        let link = self.iw(&["dev", "wlan0", "link"])?;
        Ok(scoutdrop_core::parse_link_frequency(&link))
    }
    fn p2p_is_client(&self) -> Result<bool, String> {
        let info = self.iw(&["dev", "p2p0", "info"])?;
        Ok(info.lines().any(|l| l.trim() == "type P2P-client"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::PermissionsExt};
    #[test]
    fn shared_start_and_failure_roll_back() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("tool"); let log = dir.path().join("calls");
        let body = format!("#!/bin/sh\necho \"$*\" >> '{}'\ncase \"$*\" in 'dev wlan0 link') echo 'Connected to 02:00:00:00:00:01 (on wlan0)'; printf '\\tfreq: 5220.0\\n';; *'awdlmon0 address'*) exit 1;; esac\n", log.display());
        fs::write(&script,body).unwrap(); fs::set_permissions(&script,fs::Permissions::from_mode(0o755)).unwrap();
        let mut config = Config::default(); config.paths.iw=script.display().to_string(); config.paths.ip=config.paths.iw.clone(); config.paths.awdl_probe=config.paths.iw.clone();
        assert!(RadioCtl { config:&config }.start().is_err());
        let calls=fs::read_to_string(log).unwrap(); assert!(calls.contains("ctl wlan0 5220 1")); assert!(calls.contains("ctl wlan0 0 0"));
    }
}
