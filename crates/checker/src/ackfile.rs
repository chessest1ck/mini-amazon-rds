//! The acks file: one JSON `Ack` per line, appended and flushed per acked insert.

use crate::analyze::Ack;
use anyhow::{Context, Result, bail};
use std::path::Path;

#[derive(Debug)]
pub struct AckFile {
    pub acks: Vec<Ack>,
    /// Bytes holding complete, valid lines (a truncated last line is excluded).
    pub valid_len: u64,
    /// The valid part does not end in a newline: add one before appending.
    pub needs_newline: bool,
}

/// Read every ack. A missing file is an error (callers that allow it check first).
/// An unparsable last line is a killed writer: warn and ignore it. An unparsable
/// line anywhere else is an error.
pub fn read_acks(path: &Path) -> Result<AckFile> {
    let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let lines: Vec<(usize, &str)> = text
        .split_inclusive('\n')
        .scan(0usize, |off, l| {
            let start = *off;
            *off += l.len();
            Some((start, l))
        })
        .collect();
    let last_nonempty = lines.iter().rposition(|(_, l)| !l.trim().is_empty());
    let mut acks = Vec::new();
    let mut valid_len = 0u64;
    for (i, (start, line)) in lines.iter().enumerate() {
        if line.trim().is_empty() {
            valid_len = (*start + line.len()) as u64;
            continue;
        }
        match serde_json::from_str::<Ack>(line) {
            Ok(a) => {
                acks.push(a);
                valid_len = (*start + line.len()) as u64;
            }
            Err(_) if Some(i) == last_nonempty => {
                eprintln!(
                    "warning: {}: ignoring truncated last line {} (writer was killed?)",
                    path.display(),
                    i + 1
                );
                valid_len = *start as u64;
            }
            Err(e) => bail!("{}: line {} is not a valid ack: {e}", path.display(), i + 1),
        }
    }
    let needs_newline = valid_len > 0 && !text[..valid_len as usize].ends_with('\n');
    Ok(AckFile { acks, valid_len, needs_newline })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    static N: AtomicU32 = AtomicU32::new(0);

    fn tmp(content: &str) -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!(
            "minirds-ack-{}-{}.jsonl",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::write(&p, content).unwrap();
        p
    }

    fn line(id: u64) -> String {
        format!(
            "{{\"id\":{id},\"sent_at\":\"2026-12-03T10:00:00Z\",\"acked_at\":\"2026-12-03T10:00:01Z\"}}\n"
        )
    }

    #[test]
    fn reads_all_lines() {
        let p = tmp(&format!("{}{}", line(1), line(2)));
        let f = read_acks(&p).unwrap();
        assert_eq!(f.acks.iter().map(|a| a.id).collect::<Vec<_>>(), [1, 2]);
        assert_eq!(f.valid_len, std::fs::metadata(&p).unwrap().len());
        assert!(!f.needs_newline);
    }

    #[test]
    fn last_valid_line_without_newline_needs_one() {
        let p = tmp(line(1).trim_end());
        let f = read_acks(&p).unwrap();
        assert_eq!(f.acks.len(), 1);
        assert!(f.needs_newline);
    }

    #[test]
    fn truncated_last_line_is_ignored() {
        let good = format!("{}{}", line(1), line(2));
        let p = tmp(&format!("{good}{{\"id\":3,\"sent_at\":\"2026-12"));
        let f = read_acks(&p).unwrap();
        assert_eq!(f.acks.len(), 2);
        assert_eq!(f.valid_len, good.len() as u64);
    }

    #[test]
    fn bad_line_in_the_middle_is_an_error() {
        let p = tmp(&format!("{}garbage\n{}", line(1), line(3)));
        let e = read_acks(&p).unwrap_err().to_string();
        assert!(e.contains("line 2"), "{e}");
    }

    #[test]
    fn empty_file_is_fine() {
        let f = read_acks(&tmp("")).unwrap();
        assert!(f.acks.is_empty());
        assert_eq!(f.valid_len, 0);
    }

    #[test]
    fn missing_file_is_an_error() {
        assert!(read_acks(Path::new("/nonexistent/minirds-acks.jsonl")).is_err());
    }
}
