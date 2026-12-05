use nix::sys::socket::{recvmsg, sendmsg, ControlMessage, ControlMessageOwned, MsgFlags};
use std::io::{self, IoSlice, IoSliceMut};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::net::UnixStream;

// Read exactly one byte at a time so an ancillary-data boundary cannot be lost
// when a previous line is read from the stream. Rights are attached to the
// first byte of the sendmsg containing a request.
pub fn read_line(stream: &UnixStream) -> io::Result<Option<(String, Vec<OwnedFd>)>> {
    let mut bytes = Vec::new(); let mut fds = Vec::new();
    loop {
        let mut buf = [0u8; 1]; let mut iov = [IoSliceMut::new(&mut buf)];
        let mut space = nix::cmsg_space!([i32; 64]);
        let msg = recvmsg::<()>(stream.as_raw_fd(), &mut iov, Some(&mut space), MsgFlags::MSG_CMSG_CLOEXEC).map_err(io::Error::other)?;
        if msg.flags.contains(MsgFlags::MSG_CTRUNC) { return Err(io::Error::other("too many descriptors")); }
        let count = msg.bytes;
        for c in msg.cmsgs().map_err(io::Error::other)? { if let ControlMessageOwned::ScmRights(rights) = c { for fd in rights { // SAFETY: recvmsg transfers ownership of each received descriptor.
            fds.push(unsafe { OwnedFd::from_raw_fd(fd) });
        } } }
        if count == 0 { return if bytes.is_empty() { Ok(None) } else { Err(io::Error::other("truncated line")) }; }
        if buf[0] == b'\n' { return String::from_utf8(bytes).map(|s| Some((s, fds))).map_err(io::Error::other); }
        bytes.push(buf[0]); if bytes.len() > 1024 * 1024 { return Err(io::Error::other("line too long")); }
    }
}
pub fn write_line(stream: &UnixStream, line: &str, fds: &[i32]) -> io::Result<()> {
    let data = format!("{line}\n");
    let cmsg = [ControlMessage::ScmRights(fds)];
    let controls = if fds.is_empty() { &[][..] } else { &cmsg[..] };
    let n = sendmsg::<()>(stream.as_raw_fd(), &[IoSlice::new(data.as_bytes())], controls, MsgFlags::MSG_NOSIGNAL, None).map_err(io::Error::other)?;
    if n != data.len() { return Err(io::Error::other("short socket write")); }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    #[test]
    fn descriptor_and_line_round_trip() {
        let (a, b) = UnixStream::pair().unwrap();
        let file = File::open("/dev/null").unwrap();
        write_line(&a, "{\"cmd\":\"send\"}", &[file.as_raw_fd()]).unwrap();
        let (line, fds) = read_line(&b).unwrap().unwrap();
        assert_eq!(line, "{\"cmd\":\"send\"}"); assert_eq!(fds.len(), 1);
        assert!(File::from(fds.into_iter().next().unwrap()).metadata().is_ok());
    }
}
