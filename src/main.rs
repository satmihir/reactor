//! The `reactor` binary has one mode, `reactor seat`, which runs the seat program.

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.split_first() {
        Some((mode, rest)) if mode == "seat" => std::process::exit(reactor::seat::main(rest)),
        _ => {
            eprintln!("usage: reactor seat [saved ID [DIR] | entries ID BEFORE|- LIMIT [DIR]]");
            std::process::exit(2);
        }
    }
}
