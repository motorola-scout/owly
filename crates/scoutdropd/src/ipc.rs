use nix::sys::socket::{recvmsg, sendmsg, ControlMessage, ControlMessageOwned, MsgFlags};
use std::io::{self, IoSlice, IoSliceMut, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::net::UnixStream;

// Peek up to the next newline, then receive only that line. This preserves
// SCM_RIGHTS association without consuming the next command's descriptors.
pub fn read_line(stream: &UnixStream) -> io::Result<Option<(String, Vec<OwnedFd>)>> {
    let mut bytes = Vec::new();
    let mut fds = Vec::new();
    loop {
        let mut peek = [0u8; 4096];
        let n = unsafe { libc::recv(stream.as_raw_fd(), peek.as_mut_ptr().cast(), peek.len(), libc::MSG_PEEK) };
        if n < 0 { return Err(io::Error::last_os_error()); }
        if n == 0 { return if bytes.is_empty() { Ok(None) } else { Err(io::Error::other("truncated line")) }; }
        let n = n as usize;
        let take = peek[..n].iter().position(|b| *b == b'\n').map_or(n, |i| i + 1);
        let mut buf = vec![0u8; take];
        let mut iov = [IoSliceMut::new(&mut buf)];
        let mut space = nix::cmsg_space!([i32; 64]);
        let msg = recvmsg::<()>(stream.as_raw_fd(), &mut iov, Some(&mut space), MsgFlags::MSG_CMSG_CLOEXEC).map_err(io::Error::other)?;
        let count = msg.bytes;
        let truncated = msg.flags.contains(MsgFlags::MSG_CTRUNC);
        for c in msg.cmsgs().map_err(io::Error::other)? { if let ControlMessageOwned::ScmRights(rights) = c { for fd in rights {
            fds.push(unsafe { OwnedFd::from_raw_fd(fd) });
        } } }
        if truncated { return Err(io::Error::other("too many descriptors")); }
        bytes.extend_from_slice(&buf[..count]);
        if bytes.len() > 65536 { return Err(io::Error::other("line too long")); }
        if bytes.last() == Some(&b'\n') { bytes.pop(); return String::from_utf8(bytes).map(|s| Some((s, fds))).map_err(io::Error::other); }
    }
}
pub fn write_line(stream: &UnixStream, line: &str, fds: &[i32]) -> io::Result<()> {
    let data = format!("{line}\n");
    let cmsg = [ControlMessage::ScmRights(fds)];
    let controls = if fds.is_empty() { &[][..] } else { &cmsg[..] };
    let n = sendmsg::<()>(stream.as_raw_fd(), &[IoSlice::new(data.as_bytes())], controls, MsgFlags::MSG_NOSIGNAL, None).map_err(io::Error::other)?;
    if n < data.len() { (&*stream).write_all(&data.as_bytes()[n..])?; }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    #[test]
    fn buffered_lines_keep_descriptors_with_their_request() {
        let (a,b) = UnixStream::pair().unwrap(); let f = File::open("/dev/null").unwrap();
        write_line(&a, "first", &[]).unwrap(); write_line(&a, "second", &[f.as_raw_fd()]).unwrap();
        let (line, rights) = read_line(&b).unwrap().unwrap(); assert_eq!(line,"first"); assert!(rights.is_empty());
        let (line, rights) = read_line(&b).unwrap().unwrap(); assert_eq!(line,"second"); assert_eq!(rights.len(),1);
    }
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
