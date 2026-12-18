use std::{
    fs::{self, File, OpenOptions, exists},
    io::Read,
};

use anyhow::bail;
use bytes::BytesMut;

use crate::{
    ClientState, ServerState,
    commands::command_reply,
    resp::{Frame, parse_resp},
};

pub(super) async fn open_aof(state: &ServerState) -> anyhow::Result<File> {
    let config = &state.config;
    let path = config.dir.join(&config.appenddirname);
    fs::create_dir_all(&path)?;

    let mut open_options = OpenOptions::new();

    let mut manifest_filename = config.appendfilename.clone();
    manifest_filename.push(".manifest");

    if exists(path.join(&manifest_filename))? {
        let mut manifest_file = open_options
            .read(true)
            .open(path.join(&manifest_filename))?;

        let mut manifest_contents = String::new();
        manifest_file.read_to_string(&mut manifest_contents)?;

        for line in manifest_contents.lines().rev() {
            let words = line.split_ascii_whitespace().rev();

            for (i, word) in words.enumerate() {
                if i == 0 && word != "i" {
                    break;
                }

                if i == 4 {
                    let mut aof_file =
                        open_options.read(true).append(true).open(path.join(word))?;

                    replay_aof_file(&mut aof_file, state).await?;

                    return Ok(aof_file);
                }
            }
        }

        bail!("expected type i file to be present");
    } else {
        let mut aof_filename = config.appendfilename.clone();
        aof_filename.push(".1.incr.aof");

        let aof_file = open_options
            .create(true)
            .append(true)
            .open(path.join(&aof_filename))?;

        let contents = format!("file {} seq 1 type i\n", aof_filename.to_string_lossy());
        fs::write(path.join(manifest_filename), contents)?;

        Ok(aof_file)
    }
}

async fn replay_aof_file(aof_file: &mut File, state: &ServerState) -> anyhow::Result<()> {
    let mut client = ClientState::new();

    let mut contents = Vec::new();
    aof_file.read_to_end(&mut contents)?;
    let mut contents = BytesMut::from(&contents[..]);

    parse_resp(&contents, 0)?;

    while let Some((value, next_pos)) = parse_resp(&contents, 0)? {
        let raw = contents.split_to(next_pos).freeze();
        let frame = Frame { value, raw };

        command_reply(frame, state, &mut client).await?;
    }

    Ok(())
}
