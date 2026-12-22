//! The file tools (agent §5.5): `read_file`, `write_file`, `edit_file`,
//! `list_dir`, and `remove_path`. Each runs in the node's own process on the
//! agent's [`Files`](crate::Files), and starts nothing.
//!
//! No output carries a clock or an iteration order, so each tool is a function
//! of the call and the files (actor §10). What a tool makes the host spend is
//! bounded by the caps below, never by a file's size or kind, which a command
//! chooses.

use std::collections::BTreeMap;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Read;

use serde_json::Value;
use serde_json::json;
use workflow::OnOrphan;

use crate::files::HeldFiles;
use crate::kind::FileTool;
use crate::kind::ToolBody;
use crate::kind::ToolDecl;
use crate::sandbox::ToolError;

/// Cap on `read_file` content: the journal and the model's context carry it.
const MAX_READ_BYTES: usize = 256 * 1024;

/// How far into a file `read_file` looks for its first line: the durable
/// workspace's own cap (entity-facets §5.1).
const MAX_SCAN_BYTES: u64 = 64 * 1024 * 1024;

/// Cap on the file `edit_file` reads, and on the one it writes: both are held
/// whole.
const MAX_EDIT_BYTES: usize = 8 * 1024 * 1024;

/// Cap on the entries `list_dir` returns: at the longest names, about what
/// `read_file` returns.
const MAX_ENTRIES: usize = 1000;

/// The declarations of the file tools, for a kind to declare. Every tool is
/// idempotent, so an orphaned call is re-executed (§5.3).
pub fn file_tools() -> Vec<ToolDecl> {
    let decl = |name: &str, body: ToolBody, description: &str, input_schema: Value| ToolDecl {
        name: name.to_string(),
        description: description.to_string(),
        input_schema,
        on_orphan: OnOrphan::Reexecute,
        timeout: None,
        body,
    };
    let reads = |tool: FileTool| ToolBody::Reads(tool);
    let writes = |tool: FileTool| ToolBody::Writes(tool);
    vec![
        decl(
            "read_file",
            reads(read_file),
            "Read a UTF-8 file from the agent workspace. Returns its content, \
             truncated past 256 KiB. To page a large file, pass `offset` (1-based \
             line, within the first 64 MiB) and `limit` (line count).",
            json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Workspace-relative path."},
                    "offset": {"type": "integer", "description": "1-based first line to return; defaults to 1."},
                    "limit": {"type": "integer", "description": "Maximum number of lines to return; defaults to all."}
                },
                "required": ["path"]
            }),
        ),
        decl(
            "write_file",
            writes(write_file),
            "Write a UTF-8 file into the agent workspace, creating parent \
             directories as needed. Returns the byte count written.",
            json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Workspace-relative path."},
                    "content": {"type": "string", "description": "The full file content."}
                },
                "required": ["path", "content"]
            }),
        ),
        decl(
            "edit_file",
            writes(edit_file),
            "Replace an exact string in a workspace file. `old_string` must match \
             once unless `replace_all` is set; if it is missing or not unique the \
             edit fails untouched. Prefer this over rewriting the whole file.",
            json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Workspace-relative path."},
                    "old_string": {"type": "string", "description": "Exact text to replace."},
                    "new_string": {"type": "string", "description": "Replacement text."},
                    "replace_all": {"type": "boolean", "description": "Replace every occurrence; default false (requires a unique match)."}
                },
                "required": ["path", "old_string", "new_string"]
            }),
        ),
        decl(
            "list_dir",
            reads(list_dir),
            "List a workspace directory: name, kind, and size per entry, sorted \
             by name, truncated past 1000 entries. Defaults to the workspace root.",
            json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Workspace-relative path; defaults to \".\"."}
                }
            }),
        ),
        decl(
            "remove_path",
            writes(remove_path),
            "Remove a workspace file or directory. A missing path is success; a \
             non-empty directory needs `recursive`.",
            json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Workspace-relative path."},
                    "recursive": {"type": "boolean", "description": "Remove a directory and its contents."}
                },
                "required": ["path"]
            }),
        ),
    ]
}

/// A filesystem failure as the outcome of `tool` on `path`.
fn failed<'a>(tool: &'a str, path: &'a str) -> impl Fn(std::io::Error) -> ToolError + 'a {
    move |e| ToolError::Sandbox(format!("{tool}: {path}: {e}"))
}

fn invalid(message: String) -> ToolError {
    ToolError::InvalidArguments(message)
}

fn string<'a>(input: &'a Value, key: &str) -> Result<&'a str, ToolError> {
    input
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(format!("`{key}` must be a string")))
}

fn flag(input: &Value, key: &str) -> bool {
    input.get(key).and_then(Value::as_bool).unwrap_or(false)
}

/// An optional line number or count: absent and null are `None`.
fn count(input: &Value, key: &str) -> Result<Option<usize>, ToolError> {
    match input.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => match value.as_u64() {
            Some(n) => Ok(Some(usize::try_from(n).unwrap_or(usize::MAX))),
            None => Err(invalid(format!("`{key}` must be a non-negative integer"))),
        },
    }
}

fn read_file(files: &HeldFiles, input: &Value) -> Result<Value, ToolError> {
    let path = string(input, "path")?;
    let (offset, limit) = (count(input, "offset")?, count(input, "limit")?);
    let (bytes, cut) = window(
        files,
        path,
        offset.unwrap_or(1).saturating_sub(1),
        limit.unwrap_or(usize::MAX),
    )
    .map_err(failed("read_file", path))?;
    let text = String::from_utf8_lossy(&bytes);
    let mut end = text.len().min(MAX_READ_BYTES);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    let truncated = cut || text.len() > MAX_READ_BYTES;
    Ok(json!({ "content": text[..end], "truncated": truncated }))
}

/// The bytes of `limit` lines after the first `skip`, newlines kept, and
/// whether a cap cut them short. Cut a character past [`MAX_READ_BYTES`], so
/// that every character within it is whole.
fn window(
    files: &HeldFiles,
    path: &str,
    skip: usize,
    limit: usize,
) -> std::io::Result<(Vec<u8>, bool)> {
    const KEPT: usize = MAX_READ_BYTES + '\u{10FFFF}'.len_utf8();
    let (file, _) = files.open(path)?;
    let mut scan = BufReader::new(file.take(MAX_SCAN_BYTES));
    let mut bytes = Vec::new();
    let mut ended = false;
    for _ in 0..skip {
        if scan.skip_until(b'\n')? == 0 {
            ended = true;
            break;
        }
    }
    for _ in 0..limit {
        let room = (KEPT - bytes.len()) as u64;
        if ended || room == 0 {
            break;
        }
        ended = scan.by_ref().take(room).read_until(b'\n', &mut bytes)? == 0;
    }
    // Cut short by the scan's bound: its bytes are spent before the window
    // ended, and the file goes on.
    let short = ended || !bytes.ends_with(b"\n");
    let spent = scan.buffer().is_empty() && scan.get_ref().limit() == 0;
    let past_scan = short && spent && scan.into_inner().into_inner().read(&mut [0])? > 0;
    if past_scan && bytes.is_empty() {
        return Err(std::io::Error::other(format!(
            "the first line asked for lies past the first {MAX_SCAN_BYTES} bytes"
        )));
    }
    Ok((bytes, past_scan))
}

fn write_file(files: &HeldFiles, input: &Value) -> Result<Value, ToolError> {
    let path = string(input, "path")?;
    let content = string(input, "content")?;
    files
        .write(path, content.as_bytes())
        .map_err(failed("write_file", path))?;
    Ok(json!({ "bytes": content.len() }))
}

/// An ambiguous edit fails without touching the file: `old_string` must occur,
/// and occur once unless `replace_all` is set.
fn edit_file(files: &HeldFiles, input: &Value) -> Result<Value, ToolError> {
    let path = string(input, "path")?;
    let bytes = files
        .read(path, MAX_EDIT_BYTES)
        .map_err(failed("edit_file", path))?;
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| ToolError::Sandbox(format!("edit_file: {path}: not a UTF-8 text file")))?;
    let old = string(input, "old_string")?;
    let new = string(input, "new_string")?;
    if old.is_empty() {
        return Err(invalid("`old_string` must be non-empty".to_string()));
    }
    if old == new {
        return Err(invalid(
            "`old_string` and `new_string` are identical".to_string(),
        ));
    }
    let replaced = text.matches(old).count();
    if replaced == 0 {
        return Err(invalid(format!("`old_string` not found in {path}")));
    }
    if replaced > 1 && !flag(input, "replace_all") {
        return Err(invalid(format!(
            "`old_string` occurs {replaced} times in {path}; pass replace_all or include more \
             surrounding context to make it unique"
        )));
    }
    // The call chose `new_string`, and the file how often it lands: compared
    // with the cap before the result is built.
    let edited =
        (text.len() - replaced * old.len()).saturating_add(replaced.saturating_mul(new.len()));
    if edited > MAX_EDIT_BYTES {
        return Err(ToolError::Sandbox(format!(
            "edit_file: {path}: the result is {edited} bytes, over the {MAX_EDIT_BYTES}-byte cap"
        )));
    }
    files
        .write(path, text.replace(old, new).as_bytes())
        .map_err(failed("edit_file", path))?;
    Ok(json!({ "replaced": replaced }))
}

fn list_dir(files: &HeldFiles, input: &Value) -> Result<Value, ToolError> {
    let path = match input.get("path") {
        None | Some(Value::Null) => ".",
        Some(_) => string(input, "path")?,
    };
    // Sorted by name, because the directory's own order is OS state, and cut
    // as it is read, so that a directory's size sizes nothing here.
    let mut entries = BTreeMap::new();
    let mut truncated = false;
    let listing = files.dir().read_dir(path);
    for entry in listing.map_err(failed("list_dir", path))? {
        let entry = entry.map_err(failed("list_dir", path))?;
        entries.insert(entry.file_name(), entry);
        if entries.len() > MAX_ENTRIES {
            entries.pop_last();
            truncated = true;
        }
    }
    let mut listed = Vec::new();
    for (name, entry) in entries {
        let name = name.to_string_lossy();
        let kind = entry.file_type().map_err(failed("list_dir", &name))?;
        let (kind, size) = if kind.is_file() {
            let meta = entry.metadata().map_err(failed("list_dir", &name))?;
            ("file", meta.len())
        } else if kind.is_dir() {
            ("dir", 0)
        } else if kind.is_symlink() {
            ("symlink", 0)
        } else {
            ("other", 0)
        };
        listed.push(json!({ "name": name, "kind": kind, "size": size }));
    }
    Ok(json!({ "entries": listed, "truncated": truncated }))
}

fn remove_path(files: &HeldFiles, input: &Value) -> Result<Value, ToolError> {
    let dir = files.dir();
    let path = string(input, "path")?;
    let removed = dir.remove_file(path).or_else(|_| {
        if flag(input, "recursive") {
            dir.remove_dir_all(path)
        } else {
            dir.remove_dir(path)
        }
    });
    match removed {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(failed("remove_path", path)(e)),
        _ => Ok(json!({})),
    }
}
