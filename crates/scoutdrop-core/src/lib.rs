//! Configuration and mode decisions shared by Scout Drop's control layer.

use serde::Deserialize;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    #[default]
    Auto,
    Shared,
    Go,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Selection {
    pub mode: Mode,
    pub frequency: u32,
    pub flags: u8,
}

/// Decide before changing any interfaces. An occupied P2P interface is never seized.
pub fn select_mode(mode: Mode, associated_frequency: Option<u32>, standalone_frequency: u32, p2p_is_client: bool) -> Result<Selection, &'static str> {
    let mode = match mode {
        Mode::Auto if associated_frequency.is_some() => Mode::Shared,
        Mode::Auto => Mode::Go,
        mode => mode,
    };
    match mode {
        Mode::Shared => Ok(Selection { mode, frequency: associated_frequency.ok_or("shared mode requires an associated wlan0")?, flags: 1 }),
        Mode::Go if !p2p_is_client => Err("p2p0 is not in client mode; Wi-Fi Direct may be in use"),
        Mode::Go => Ok(Selection { mode, frequency: standalone_frequency, flags: 50 }),
        Mode::Auto => unreachable!(),
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct Paths {
    pub iw: String,
    pub awdl_probe: String,
    pub ip: String,
    #[serde(flatten)]
    pub unknown: BTreeMap<String, toml::Value>,
}
impl Default for Paths {
    fn default() -> Self { Self { iw: "/system_ext/bin/scoutdrop-tools/iw".into(), awdl_probe: "/system_ext/bin/scoutdrop-tools/awdl_probe".into(), ip: "/system/bin/ip".into(), unknown: BTreeMap::new() } }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct Config {
    pub mode: Mode,
    pub standalone_freq: u32,
    pub awdl_mac: String,
    pub socket: String,
    pub state_dir: String,
    pub paths: Paths,
    pub idle_timeout_s: u64,
    pub allow_shell: bool,
    pub allowed_uids: Vec<u32>,
    pub allowed_gids: Vec<u32>,
    pub max_clients: usize,
    pub quirks_path: String,
    #[serde(flatten)]
    pub extra: BTreeMap<String, toml::Value>,
}
impl Default for Config {
    fn default() -> Self { Self { mode: Mode::Auto, standalone_freq: 5745, awdl_mac: "2a:11:22:33:44:55".into(), socket: "/dev/socket/scoutdrop".into(), state_dir: "/data/misc/scoutdrop".into(), paths: Paths::default(), idle_timeout_s: 600, allow_shell: false, allowed_uids: vec![], allowed_gids: vec![5002], max_clients: 32, quirks_path: "/system_ext/etc/scoutdrop/drivers.toml".into(), extra: BTreeMap::new() } }
}

/// Recursively overlay TOML tables; scalar and array values replace the default.
pub fn merge(base: &mut toml::Value, overlay: toml::Value) {
    match (base, overlay) {
        (toml::Value::Table(base), toml::Value::Table(overlay)) => {
            for (key, value) in overlay {
                if let Some(old) = base.get_mut(&key) { merge(old, value); } else { base.insert(key, value); }
            }
        }
        (base, value) => *base = value,
    }
}

pub fn parse_config(defaults: &str, overrides: &str) -> Result<Config, String> {
    let mut base: toml::Value = toml::from_str(defaults).map_err(|e| format!("defaults: {e}"))?;
    let overlay: toml::Value = toml::from_str(overrides).map_err(|e| format!("override: {e}"))?;
    merge(&mut base, overlay);
    let config: Config = base.try_into().map_err(|e| format!("configuration: {e}"))?;
    for key in config.extra.keys() {
        if !["station", "allow_untested", "reconnect_after", "country", "channels", "aggregation", "tx_rate", "hostapd", "tx_amsdu", "tx_air_ahead_us", "tx_air_overhead_us"].contains(&key.as_str()) { eprintln!("warning: unknown config key {key}"); }
    }
    for key in config.paths.unknown.keys() { if !["owly", "owlyd"].contains(&key.as_str()) { eprintln!("warning: unknown paths key {key}"); } }
    if config.max_clients == 0 { return Err("max_clients must be positive".into()); }
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn override_merges_tables_and_retains_other_values() {
        let c = parse_config("mode='go'\nstandalone_freq=5180\n[paths]\niw='/tmp/iw'\n", "mode='auto'\n[paths]\nawdl_probe='/tmp/probe'\n").unwrap();
        assert_eq!(c.mode, Mode::Auto);
        assert_eq!(c.standalone_freq, 5180);
        assert_eq!(c.paths.iw, "/tmp/iw");
        assert_eq!(c.paths.awdl_probe, "/tmp/probe");
    }
    #[test]
    fn mode_selection_never_steals_p2p() {
        assert_eq!(select_mode(Mode::Auto, Some(5220), 5745, false).unwrap(), Selection { mode: Mode::Shared, frequency: 5220, flags: 1 });
        assert_eq!(select_mode(Mode::Auto, None, 5745, true).unwrap(), Selection { mode: Mode::Go, frequency: 5745, flags: 50 });
        assert!(select_mode(Mode::Go, None, 5745, false).is_err());
        assert!(select_mode(Mode::Shared, None, 5745, true).is_err());
    }
}

/// A request is one JSON object on one line; unexpected commands are rejected.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(tag = "cmd", rename_all = "lowercase")]
pub enum Command {
    Start,
    Stop,
    Status,
    Browse { seconds: Option<u64> },
    Send { target: String, files: Vec<FileInfo> },
    Sendurl { target: String, url: String },
    Receive { name: Option<String> },
    Accept,
    Decline,
    Cancel,
    Get { key: String },
    Set { key: String, value: serde_json::Value, #[serde(default)] persist: bool },
    Reload,
    Fetch { transfer: String, index: usize },
    Ack { transfer: String },
    Stats,
    Log { level: String },
}

#[derive(Debug, Deserialize, PartialEq)]
pub struct FileInfo { pub name: String, pub size: u64, pub mime: String }

pub fn parse_command(line: &str) -> Result<Command, serde_json::Error> {
    serde_json::from_str(line)
}

#[cfg(test)]
mod protocol_tests {
    use super::*;
    #[test]
    fn parses_requests_and_rejects_missing_fields_or_unknown_verbs() {
        assert_eq!(parse_command(r#"{"cmd":"set","key":"mode","value":"go","persist":true}"#).unwrap(), Command::Set { key: "mode".into(), value: "go".into(), persist: true });
        assert!(parse_command(r#"{"cmd":"send","to":"peer"}"#).is_err());
        assert!(parse_command(r#"{"cmd":"destroy"}"#).is_err());
        assert!(parse_command("not json").is_err());
    }
}

/// The narrow interface that the eventual radio controller uses to inspect the
/// Wi-Fi state. Implementations own all calls to iw and the vendor probe.
pub trait RadioProbe {
    fn associated_frequency(&self) -> Result<Option<u32>, String>;
    fn p2p_is_client(&self) -> Result<bool, String>;
}

/// Read the live state before selecting a mode. Forced shared mode does not
/// need to query the P2P type; it doesn't take ownership of that interface.
/// The station frequency from `iw dev wlan0 link`; None when not connected.
/// iw 6.x prints `freq: 5220.0`, older releases `freq: 5220`.
pub fn parse_link_frequency(link: &str) -> Option<u32> {
    if !link.lines().any(|l| l.starts_with("Connected to ")) { return None; }
    link.lines().find_map(|l| {
        let v = l.trim().strip_prefix("freq:")?.trim();
        let mhz: f64 = v.split_whitespace().next()?.parse().ok()?;
        (mhz >= 2400.0 && mhz < 7200.0).then_some(mhz.round() as u32)
    })
}

#[cfg(test)]
mod link_tests {
    use super::parse_link_frequency;
    #[test]
    fn parses_iw_link_output() {
        assert_eq!(parse_link_frequency("Connected to 02:00:00:00:00:01 (on wlan0)\n\tSSID: x\n\tfreq: 5220.0\n"), Some(5220));
        assert_eq!(parse_link_frequency("Connected to 02:00:00:00:00:01 (on wlan0)\n\tfreq: 2437\n"), Some(2437));
        assert_eq!(parse_link_frequency("Not connected.\n"), None);
    }
}

pub fn probe_selection(probe: &impl RadioProbe, mode: Mode, standalone: u32) -> Result<Selection, String> {
    let frequency = probe.associated_frequency()?;
    let needs_go = mode == Mode::Go || (mode == Mode::Auto && frequency.is_none());
    let is_client = if needs_go { probe.p2p_is_client()? } else { true };
    select_mode(mode, frequency, standalone, is_client).map_err(str::to_string)
}

#[cfg(test)]
mod radio_probe_tests {
    use super::*;
    struct Fake { frequency: Option<u32>, client: bool }
    impl RadioProbe for Fake {
        fn associated_frequency(&self) -> Result<Option<u32>, String> { Ok(self.frequency) }
        fn p2p_is_client(&self) -> Result<bool, String> { Ok(self.client) }
    }
    #[test]
    fn probes_before_choosing_and_rejects_an_occupied_go() {
        let occupied = Fake { frequency: None, client: false };
        assert!(probe_selection(&occupied, Mode::Auto, 5745).is_err());
        let connected = Fake { frequency: Some(5220), client: false };
        assert_eq!(probe_selection(&connected, Mode::Auto, 5745).unwrap().frequency, 5220);
    }
}
