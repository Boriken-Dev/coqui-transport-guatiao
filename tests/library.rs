//! A transport in a native library, loaded through the registry from its file: the provider's id, the kind's
//! table and the schema all cross the C ABI, and so do the connections.
#![allow(
    clippy::std_instead_of_core,
    clippy::std_instead_of_alloc,
    clippy::alloc_instead_of_core,
    reason = "a test names what it uses from std"
)]

use std::path::{Path, PathBuf};

use coqui_transport_guatiao::Transport;
use coqui_transport_guatiao::contract::Contract;
use coqui_transport_guatiao::guatiao::library::Registry;
use coqui_transport_guatiao::guatiao::{Map, Value};

/// The library cargo built for the example, wherever this cargo puts it: before 1.100 in the profile's
/// `examples/`, since 1.100 in a folder of its package under `build/`. The profile folder is the first ancestor of
/// the test binary with a `deps/` or `examples/` folder; the newest file of the exact name wins.
fn library() -> PathBuf {
    let name = format!(
        "{}pipe_library{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    );
    let tests = std::env::current_exe().expect("the test knows where it is");
    let profile = tests
        .ancestors()
        .skip(1)
        .find(|dir| dir.join("deps").is_dir() || dir.join("examples").is_dir())
        .expect("a test binary is in a target/<profile> folder");
    let mut found: Vec<PathBuf> = [
        profile.join(&name),
        profile.join("deps").join(&name),
        profile.join("examples").join(&name),
    ]
    .into_iter()
    .filter(|path| path.is_file())
    .collect();
    let mut folders = vec![profile.join("build")];
    while let Some(folder) = folders.pop() {
        let Ok(entries) = std::fs::read_dir(&folder) else {
            continue;
        };
        for entry in entries.filter_map(Result::ok) {
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() {
                folders.push(entry.path());
            } else if entry.file_name().to_string_lossy() == name {
                found.push(entry.path());
            }
        }
    }
    found.sort_by_key(|path| {
        core::cmp::Reverse(path.metadata().and_then(|meta| meta.modified()).ok())
    });
    found
        .into_iter()
        .next()
        .unwrap_or_else(|| profile.join("examples").join(name))
}

fn endpoint(directory: &Path, name: &str) -> String {
    if cfg!(windows) {
        format!("pipe:coqui-tg-lib-{}-{name}", std::process::id())
    } else {
        format!("unix:{}/{name}.sock", directory.display())
    }
}

#[test]
fn a_library_offers_its_transport_to_a_host_that_only_has_the_file() {
    let mut registry = Registry::new("library-tests", "1.0");
    registry
        .load_file(&library())
        .expect("the library loads once cargo built it (`cargo build --examples --features pipe`)");
    let offer = registry
        .offer::<dyn Transport>("pipe")
        .expect("the library offers the id the provider declares")
        .expect("its table is this crate's kind");
    assert!(offer.config_schema().is_some());
    let transport = offer
        .instantiate(&Value::from(Map::new()))
        .expect("an instance from the library");
    let directory = tempfile::tempdir().expect("a directory");
    let suite = Contract::new(
        "the pipe library",
        endpoint(directory.path(), "one"),
        endpoint(directory.path(), "two"),
    )
    .unreachable(endpoint(directory.path(), "nobody"));
    if let Err(failures) = suite.run(&transport) {
        panic!("{failures}");
    }
}
