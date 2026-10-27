use std::{env, fs, path::Path};

fn collect(root: &Path, dir: &Path, output: &mut String) {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .expect("webui/dist is required; run npm ci && npm run build in webui")
        .map(|e| e.unwrap().path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            collect(root, &path, output);
            continue;
        }
        let name = path.strip_prefix(root).unwrap().to_str().unwrap();
        let mime = match path.extension().and_then(|s| s.to_str()) {
            Some("html") => "text/html; charset=utf-8",
            Some("js") => "text/javascript; charset=utf-8",
            Some("css") => "text/css; charset=utf-8",
            Some("svg") => "image/svg+xml",
            Some("txt") => "text/plain; charset=utf-8",
            _ => panic!("unexpected UI asset: {name}"),
        };
        output.push_str(&format!(
            "({:?}, {:?}, include_bytes!({:?})),\n",
            format!("/{name}"),
            mime,
            path
        ));
    }
}

fn main() {
    println!("cargo:rerun-if-changed=webui/dist");
    let root = Path::new(&env::var("CARGO_MANIFEST_DIR").unwrap()).join("webui/dist");
    assert!(
        root.join("index.html").exists(),
        "build webui assets before compiling"
    );
    let mut output = String::from("static ASSETS: &[(&str, &str, &[u8])] = &[\n");
    collect(&root, &root, &mut output);
    output.push_str("];\n");
    fs::write(
        Path::new(&env::var("OUT_DIR").unwrap()).join("webui_assets.rs"),
        output,
    )
    .unwrap();
}
