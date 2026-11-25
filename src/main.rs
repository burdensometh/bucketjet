fn main() {
    let code = bucketjet::service::main_entry(std::env::args().skip(1));
    std::process::exit(code);
}
