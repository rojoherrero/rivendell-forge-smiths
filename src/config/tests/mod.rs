mod env;
mod loader;
mod schema;
mod validate;

use std::collections::HashMap;
use std::io;

use super::LoadOptions;

pub(super) fn repo_default_yaml() -> String {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/config/default.yaml");
    std::fs::read_to_string(path).expect("read repo config/default.yaml")
}

pub(super) fn with_mem_options<T, F>(
    default_paths: &[&str],
    env_map: HashMap<&str, &str>,
    file_map: HashMap<&str, String>,
    run: F,
) -> T
where
    F: FnOnce(&LoadOptions<'_>) -> T,
{
    let getenv = |k: &str| env_map.get(k).map(|v| (*v).to_string());
    let read_file = |p: &str| {
        file_map
            .get(p)
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("missing {p}")))
    };
    let opts = LoadOptions {
        default_paths,
        getenv: &getenv,
        read_file: &read_file,
    };
    run(&opts)
}
