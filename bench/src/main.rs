//! Load and measurements for servers that speak the protocol of Redis or memcached. See README.md in this folder.
mod faults;
mod load;
mod replay;
mod tools;

fn main() {
    let mut words: Vec<String> = std::env::args().skip(1).collect();
    let what = if words.is_empty() { String::new() } else { words.remove(0) };
    let o = tools::Options::new(words);
    match &what[..] {
        "load" => load::load(&o),
        "fill" => load::fill(&o),
        "replay" => replay::replay(&o),
        "faults" => faults::faults(&o),
        _ => {
            eprintln!("{}\n\n{}\n\n{}", load::HELP, replay::HELP, faults::HELP);
            std::process::exit(2);
        }
    }
}
