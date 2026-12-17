use std::fs::{self, File, OpenOptions, exists};

use crate::Config;

pub(super) fn open_aof(config: &Config) -> anyhow::Result<File> {
    let path = config.dir.join(&config.appenddirname);
    fs::create_dir_all(&path)?;

    let mut open_options = OpenOptions::new();
    let mut filename = config.appendfilename.clone();
    filename.push(".1.incr.aof");

    if exists(path.join(&filename))? {
        todo!()
    }

    let file = open_options
        .create(true)
        .append(true)
        .open(path.join(&filename))?;

    let mut manifest_filename = config.appendfilename.clone();
    manifest_filename.push(".manifest");
    let contents = format!("file {} seq 1 type i\n", filename.to_string_lossy());
    fs::write(path.join(manifest_filename), contents)?;

    Ok(file)
}
