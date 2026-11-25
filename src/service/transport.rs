use super::format::{Json, object};
use super::protocol;
use crate::engine::Engine;
use crate::journal::Fault;
use crate::{Error, Result};
use std::io::{self, BufRead, BufReader, Write};
use std::net::{Ipv4Addr, Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::Duration;

const MAX_COMMAND: usize = 16 * 1024 * 1024;
const MAX_CLIENTS: usize = 24;
const CLIENT_TIMEOUT: Duration = Duration::from_secs(20);

fn line<I: BufRead>(input: &mut I) -> Result<Option<String>> {
    let mut collected = Vec::new();
    loop {
        let bytes = input.fill_buf()?;
        if bytes.is_empty() {
            break;
        }
        let length = bytes.iter().position(|byte| *byte == b'\n').map_or(bytes.len(), |index| index + 1);
        if collected.len() + length > MAX_COMMAND {
            return Err(Error::Invalid(format!("command exceeds {MAX_COMMAND} bytes")));
        }
        let complete = bytes[length - 1] == b'\n';
        collected.extend_from_slice(&bytes[..length]);
        input.consume(length);
        if complete {
            break;
        }
    }
    if collected.is_empty() {
        return Ok(None);
    }
    let input = String::from_utf8(collected)
        .map_err(|_| Error::Invalid("command line is not UTF-8".into()))?;
    Ok(Some(input))
}

fn execute(engine: &mut Engine, input: &str, local: bool) -> Json {
    let args: Vec<_> = input.split_whitespace().collect();
    protocol::response(protocol::execute(engine, &args, Fault::None, local))
}

fn write_line(writer: &mut impl Write, response: Json) -> Result<()> {
    writeln!(writer, "{}", response.render())?;
    writer.flush()?;
    Ok(())
}

pub fn session(mut engine: Engine) -> Result<()> {
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    while let Some(content) = line(&mut input)? {
        if content.trim().is_empty() || content.trim_start().starts_with('#') {
            continue;
        }
        if content.trim() == "quit" {
            write_line(&mut output, protocol::response(Ok("bye".into())))?;
            break;
        }
        write_line(&mut output, execute(&mut engine, &content, true))?;
    }
    Ok(())
}

fn store(engine: &Mutex<Engine>) -> Result<MutexGuard<'_, Engine>> {
    engine.lock().map_err(|_| Error::Stopped("engine worker panicked".into()))
}

struct ClientPermit(Arc<AtomicUsize>);

impl ClientPermit {
    fn acquire(active: &Arc<AtomicUsize>) -> Option<Self> {
        let claim = active.fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
            (count < MAX_CLIENTS).then_some(count + 1)
        });
        claim.ok().map(|_| Self(Arc::clone(active)))
    }
}

impl Drop for ClientPermit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn one_request(stream: &mut TcpStream, engine: &Mutex<Engine>) -> Result<()> {
    stream.set_read_timeout(Some(CLIENT_TIMEOUT))?;
    stream.set_write_timeout(Some(CLIENT_TIMEOUT))?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let request = match line(&mut reader) {
        Ok(Some(request)) => request,
        Ok(None) => return Ok(()),
        Err(error) => return write_line(stream, protocol::response(Err(error))),
    };
    let reply = match store(engine) {
        Ok(mut engine) => execute(&mut engine, &request, false),
        Err(error) => protocol::response(Err(error)),
    };
    write_line(stream, reply)
}

fn launch_balancer(engine: &Arc<Mutex<Engine>>, interval: Duration) -> Result<()> {
    let engine = Arc::downgrade(engine);
    thread::Builder::new().name("bucketjet-balance".into()).spawn(move || {
        loop {
            thread::sleep(interval);
            let Some(engine) = engine.upgrade() else { break };
            match store(&engine).and_then(|mut engine| engine.balance()) {
                Ok(Some(report)) => eprintln!(
                    "balance generation={} layout={} moved={} read_pages={}",
                    report.generation, report.layout, report.moved, report.read.pages
                ),
                Ok(None) => {}
                Err(error) => eprintln!("balance error: {error}"),
            }
        }
    })?;
    Ok(())
}

pub fn serve(engine: Engine, port: u16, interval: Option<Duration>) -> Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
    let port = listener.local_addr()?.port();
    let engine = Arc::new(Mutex::new(engine));
    let clients = Arc::new(AtomicUsize::new(0));
    if let Some(interval) = interval {
        launch_balancer(&engine, interval)?;
    }
    write_line(
        &mut io::stdout().lock(),
        protocol::response(Ok(object([("port", u32::from(port).into())]))),
    )?;
    for stream in listener.incoming() {
        let mut stream = match stream {
            Ok(stream) => stream,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        };
        let Some(permit) = ClientPermit::acquire(&clients) else {
            let _ = stream.set_write_timeout(Some(Duration::from_millis(100)));
            let _ = write_line(&mut stream, protocol::response(Err(Error::Busy("too many clients".into()))));
            continue;
        };
        let engine = Arc::clone(&engine);
        if let Err(error) = thread::Builder::new().name("bucketjet-client".into()).spawn(move || {
            let _permit = permit;
            if let Err(error) = one_request(&mut stream, &engine) {
                eprintln!("client: {error}");
            }
        }) {
            eprintln!("cannot start client worker: {error}");
        }
    }
    Ok(())
}

pub fn client(port: u16, command: &[String]) -> Result<()> {
    if command.iter().any(|word| word.chars().any(char::is_whitespace)) {
        return Err(Error::Invalid("use hexadecimal fields for words containing whitespace".into()));
    }
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))?;
    stream.set_read_timeout(Some(CLIENT_TIMEOUT))?;
    stream.set_write_timeout(Some(CLIENT_TIMEOUT))?;
    writeln!(stream, "{}", command.join(" "))?;
    stream.shutdown(Shutdown::Write)?;
    let mut reader = BufReader::new(stream);
    if io::copy(&mut reader, &mut io::stdout().lock())? == 0 {
        return Err(Error::Stopped("server closed before responding".into()));
    }
    Ok(())
}
