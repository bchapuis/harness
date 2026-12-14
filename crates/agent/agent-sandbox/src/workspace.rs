//! The `Workspace` tier (agent-sandbox §5.1): the typed file tools over the
//! agent's capability handle.
//!
//! The [`Dir`] handle is the confinement: `cap-std` resolves every component
//! inside it, so `..`, an absolute path, and an out-pointing symlink name
//! nothing (S1). No path is sanitized here, on purpose: filtering leaves the
//! escape representable. No output carries a clock or an iteration order, so
//! each tool is a function of the call and the files (actor §10).

use std::path::Path;

use agent::OnOrphan;
use agent::Tier;
use agent::ToolDecl;
use agent::ToolError;
use cap_std::fs::Dir;
use serde_json::Value;
use serde_json::json;

/// Cap on `read_file` content: the journal and the model's context carry it.
const MAX_READ_BYTES: usize = 256 * 1024;

/// The tier's declarations. Every tool is idempotent, so an orphaned call is
/// re-executed (agent §5.3).
pub(crate) fn tools() -> Vec<ToolDecl> {
    let decl = |name: &str, description: &str, input_schema: Value| ToolDecl {
        name: name.to_string(),
        description: description.to_string(),
        input_schema,
        tier: Tier::Workspace,
        on_orphan: OnOrphan::Reexecute,
        timeout: None,
    };
    vec![
        decl(
            "read_file",
            "Read a UTF-8 file from the agent workspace. Returns its content, \
             truncated past 256 KiB. To page a large file, pass `offset` (1-based \
             line) and `limit` (line count).",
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
            "List a workspace directory: name, kind, and size per entry, sorted \
             by name. Defaults to the workspace root.",
            json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Workspace-relative path; defaults to \".\"."}
                }
            }),
        ),
        decl(
            "remove_path",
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

pub(crate) fn call(dir: &Dir, name: &str, input: &Value) -> Result<Value, ToolError> {
    match name {
        "read_file" => read_file(dir, input),
        "write_file" => write_file(dir, input),
        "edit_file" => edit_file(dir, input),
        "list_dir" => list_dir(dir, input),
        "remove_path" => remove_path(dir, input),
        other => Err(crate::unknown_tool(other)),
    }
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

fn read_file(dir: &Dir, input: &Value) -> Result<Value, ToolError> {
    let path = string(input, "path")?;
    let (offset, limit) = (count(input, "offset")?, count(input, "limit")?);
    let bytes = dir.read(path).map_err(failed("read_file", path))?;
    let text = String::from_utf8_lossy(&bytes);
    // The line window first, then the cap. `split_inclusive` keeps each
    // line's newline, so the window is the file's own bytes.
    let content: String = text
        .split_inclusive('\n')
        .skip(offset.unwrap_or(1).saturating_sub(1))
        .take(limit.unwrap_or(usize::MAX))
        .collect();
    let truncated = content.len() > MAX_READ_BYTES;
    let mut end = content.len().min(MAX_READ_BYTES);
    while !content.is_char_boundary(end) {
        end -= 1;
    }
    Ok(json!({ "content": content[..end], "truncated": truncated }))
}

fn write_file(dir: &Dir, input: &Value) -> Result<Value, ToolError> {
    let path = string(input, "path")?;
    let content = string(input, "content")?;
    if let Some(parent) = Path::new(path).parent().and_then(Path::to_str)
        && !parent.is_empty()
    {
        dir.create_dir_all(parent)
            .map_err(failed("write_file", parent))?;
    }
    dir.write(path, content)
        .map_err(failed("write_file", path))?;
    Ok(json!({ "bytes": content.len() }))
}

/// An ambiguous edit fails without touching the file: `old_string` must occur,
/// and occur once unless `replace_all` is set.
fn edit_file(dir: &Dir, input: &Value) -> Result<Value, ToolError> {
    let path = string(input, "path")?;
    let bytes = dir.read(path).map_err(failed("edit_file", path))?;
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
    dir.write(path, text.replace(old, new))
        .map_err(failed("edit_file", path))?;
    Ok(json!({ "replaced": replaced }))
}

fn list_dir(dir: &Dir, input: &Value) -> Result<Value, ToolError> {
    let path = match input.get("path") {
        None | Some(Value::Null) => ".",
        Some(_) => string(input, "path")?,
    };
    let mut entries = Vec::new();
    for entry in dir.read_dir(path).map_err(failed("list_dir", path))? {
        let entry = entry.map_err(failed("list_dir", path))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let kind = entry.file_type().map_err(failed("list_dir", &name))?;
        let size = if kind.is_file() {
            entry.metadata().map_err(failed("list_dir", &name))?.len()
        } else {
            0
        };
        let kind = if kind.is_dir() {
            "dir"
        } else if kind.is_symlink() {
            "symlink"
        } else {
            "file"
        };
        entries.push((name, kind, size));
    }
    // Sorted by name: the directory's own order is OS state.
    entries.sort();
    let entries: Vec<Value> = entries
        .into_iter()
        .map(|(name, kind, size)| json!({ "name": name, "kind": kind, "size": size }))
        .collect();
    Ok(json!({ "entries": entries }))
}

fn remove_path(dir: &Dir, input: &Value) -> Result<Value, ToolError> {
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
