import re
from pathlib import Path

from langchain.tools import ToolRuntime, tool
from langgraph.typing import ContextT

from deerflow.agents.thread_state import ThreadDataState, ThreadState
from deerflow.config.paths import VIRTUAL_PATH_PREFIX
from deerflow.sandbox.exceptions import (
    SandboxError,
    SandboxNotFoundError,
    SandboxRuntimeError,
)
from deerflow.sandbox.sandbox import Sandbox
from deerflow.sandbox.sandbox_provider import get_sandbox_provider

_ABSOLUTE_PATH_PATTERN = re.compile(r"(?<![:\w])/(?:[^\s\"'`;&|<>()]+)")
_LOCAL_BASH_SYSTEM_PATH_PREFIXES = (
    "/bin/",
    "/usr/bin/",
    "/usr/sbin/",
    "/sbin/",
    "/opt/homebrew/bin/",
    "/dev/",
)
_REPO_ROOT = Path(__file__).resolve().parents[5]
_DATASETS_VIRTUAL_PREFIX = "/mnt/datasets"
_SKILLS_VIRTUAL_PREFIX = "/mnt/skills"
_READ_ONLY_LOCAL_DATASET_MAPPINGS = {
    "/mnt/datasets": str((_REPO_ROOT / "datasets").resolve()),
    "/mnt/datasets/network-traffic": str((_REPO_ROOT / "datasets" / "network-traffic").resolve()),
    "/mnt/datasets/policies-regulations": str((_REPO_ROOT / "datasets" / "policies-regulations").resolve()),
}
_DATASET_PATH_ALIASES = {
    "datasets": "/mnt/datasets",
    "./datasets": "/mnt/datasets",
    "datasets/network-traffic": "/mnt/datasets/network-traffic",
    "./datasets/network-traffic": "/mnt/datasets/network-traffic",
    "datasets/policies-regulations": "/mnt/datasets/policies-regulations",
    "./datasets/policies-regulations": "/mnt/datasets/policies-regulations",
}
_UPLOADS_VIRTUAL_PREFIX = f"{VIRTUAL_PATH_PREFIX}/uploads/"
_TEXT_DATA_FILE_EXTENSIONS = {".csv", ".json", ".jsonl"}
_BINARY_DATA_FILE_EXTENSIONS = {".parquet", ".xlsx", ".xls", ".pcap", ".pcapng", ".cap"}
_DEFAULT_DATA_PREVIEW_LINES = 20
_MAX_DATA_PREVIEW_LINES = 50
_SANDBOX_CONNECTION_ERROR_MARKERS = (
    "[Errno 111]",
    "Connection refused",
    "Failed to establish a new connection",
    "Max retries exceeded",
)


def _is_sandbox_connection_error(output: str) -> bool:
    """Return True when a sandbox command result is a transport-level failure."""
    if not output.startswith("Error:"):
        return False
    return any(marker in output for marker in _SANDBOX_CONNECTION_ERROR_MARKERS)


def _invalidate_runtime_sandbox(runtime: ToolRuntime[ContextT, ThreadState], sandbox_id: str) -> None:
    """Drop a stale sandbox from runtime state/provider so the next call reacquires it."""
    if sandbox_id != "local":
        try:
            get_sandbox_provider().destroy(sandbox_id)  # type: ignore[attr-defined]
        except AttributeError:
            get_sandbox_provider().release(sandbox_id)
        except Exception:
            # Best-effort cleanup. Reacquire below will still discover/create.
            pass

    if runtime.state is not None:
        runtime.state.pop("sandbox", None)
    runtime.context.pop("sandbox_id", None)


def replace_virtual_path(path: str, thread_data: ThreadDataState | None) -> str:
    """Replace virtual /mnt/user-data paths with actual thread data paths.

    Mapping:
        /mnt/user-data/workspace/* -> thread_data['workspace_path']/*
        /mnt/user-data/uploads/* -> thread_data['uploads_path']/*
        /mnt/user-data/outputs/* -> thread_data['outputs_path']/*

    Args:
        path: The path that may contain virtual path prefix.
        thread_data: The thread data containing actual paths.

    Returns:
        The path with virtual prefix replaced by actual path.
    """
    if thread_data is None:
        return path

    path = normalize_dataset_virtual_path(path)

    mappings = {
        **_read_only_virtual_to_actual_mappings(),
        **_thread_virtual_to_actual_mappings(thread_data),
    }
    if not mappings:
        return path

    # Longest-prefix-first replacement with segment-boundary checks.
    for virtual_base, actual_base in sorted(mappings.items(), key=lambda item: len(item[0]), reverse=True):
        if path == virtual_base:
            return actual_base
        if path.startswith(f"{virtual_base}/"):
            rest = path[len(virtual_base) :].lstrip("/")
            return str(Path(actual_base) / rest) if rest else actual_base

    return path


def _thread_virtual_to_actual_mappings(thread_data: ThreadDataState) -> dict[str, str]:
    """Build virtual-to-actual path mappings for a thread."""
    mappings: dict[str, str] = {}

    workspace = thread_data.get("workspace_path")
    uploads = thread_data.get("uploads_path")
    outputs = thread_data.get("outputs_path")

    if workspace:
        mappings[f"{VIRTUAL_PATH_PREFIX}/workspace"] = workspace
    if uploads:
        mappings[f"{VIRTUAL_PATH_PREFIX}/uploads"] = uploads
    if outputs:
        mappings[f"{VIRTUAL_PATH_PREFIX}/outputs"] = outputs

    # Also map the virtual root when all known dirs share the same parent.
    actual_dirs = [Path(p) for p in (workspace, uploads, outputs) if p]
    if actual_dirs:
        common_parent = str(Path(actual_dirs[0]).parent)
        if all(str(path.parent) == common_parent for path in actual_dirs):
            mappings[VIRTUAL_PATH_PREFIX] = common_parent

    return mappings


def _read_only_virtual_to_actual_mappings() -> dict[str, str]:
    """Build virtual-to-actual mappings for shared read-only dataset roots."""
    mappings = {
        virtual: actual
        for virtual, actual in _READ_ONLY_LOCAL_DATASET_MAPPINGS.items()
        if Path(actual).exists()
    }
    try:
        from deerflow.config import get_app_config

        config = get_app_config()
        skills_path = config.skills.get_skills_path()
        if skills_path.exists():
            mappings[config.skills.container_path] = str(skills_path.resolve())
    except Exception:
        pass

    return mappings


def _thread_actual_to_virtual_mappings(thread_data: ThreadDataState) -> dict[str, str]:
    """Build actual-to-virtual mappings for output masking."""
    return {actual: virtual for virtual, actual in _thread_virtual_to_actual_mappings(thread_data).items()}


def normalize_dataset_virtual_path(path: str) -> str:
    """Normalize supported dataset-relative aliases into sandbox virtual paths."""
    normalized = path.strip()
    for alias, virtual_base in sorted(_DATASET_PATH_ALIASES.items(), key=lambda item: len(item[0]), reverse=True):
        if normalized == alias:
            return virtual_base
        if normalized.startswith(f"{alias}/"):
            rest = normalized[len(alias) :].lstrip("/")
            return f"{virtual_base}/{rest}" if rest else virtual_base
    return normalized


def _is_uploaded_data_file(requested_path: str) -> bool:
    normalized = normalize_dataset_virtual_path(requested_path)
    if not normalized.startswith(_UPLOADS_VIRTUAL_PREFIX):
        return False
    lower_path = normalized.lower()
    return any(
        lower_path.endswith(ext)
        for ext in (*_TEXT_DATA_FILE_EXTENSIONS, *_BINARY_DATA_FILE_EXTENSIONS)
    )


def _is_local_dataset_data_file(requested_path: str) -> bool:
    normalized = normalize_dataset_virtual_path(requested_path)
    if not (
        normalized == _DATASETS_VIRTUAL_PREFIX
        or normalized.startswith(f"{_DATASETS_VIRTUAL_PREFIX}/")
    ):
        return False
    lower_path = normalized.lower()
    return any(
        lower_path.endswith(ext)
        for ext in (*_TEXT_DATA_FILE_EXTENSIONS, *_BINARY_DATA_FILE_EXTENSIONS)
    )


def _data_file_kind(requested_path: str) -> str | None:
    lower_path = normalize_dataset_virtual_path(requested_path).lower()
    for ext in _TEXT_DATA_FILE_EXTENSIONS:
        if lower_path.endswith(ext):
            return "text"
    for ext in _BINARY_DATA_FILE_EXTENSIONS:
        if lower_path.endswith(ext):
            return "binary"
    return None


def normalize_dataset_virtual_paths_in_command(command: str) -> str:
    """Rewrite supported dataset-relative aliases inside bash commands."""
    result = command
    for alias, virtual_base in sorted(_DATASET_PATH_ALIASES.items(), key=lambda item: len(item[0]), reverse=True):
        pattern = re.compile(rf"(?<![\w./-]){re.escape(alias)}(?=$|/)")
        result = pattern.sub(virtual_base, result)
    return result


def mask_local_paths_in_output(output: str, thread_data: ThreadDataState | None) -> str:
    """Mask host absolute paths from local sandbox output using virtual paths."""
    if thread_data is None:
        return output

    mappings = _thread_actual_to_virtual_mappings(thread_data)
    if not mappings:
        return output

    result = output
    for actual_base, virtual_base in sorted(mappings.items(), key=lambda item: len(item[0]), reverse=True):
        raw_base = str(Path(actual_base))
        resolved_base = str(Path(actual_base).resolve())
        for base in {raw_base, resolved_base}:
            escaped_actual = re.escape(base)
            pattern = re.compile(escaped_actual + r"(?:/[^\s\"';&|<>()]*)?")

            def replace_match(match: re.Match) -> str:
                matched_path = match.group(0)
                if matched_path == base:
                    return virtual_base
                relative = matched_path[len(base) :].lstrip("/")
                return f"{virtual_base}/{relative}" if relative else virtual_base

            result = pattern.sub(replace_match, result)

    return result


def resolve_local_tool_path(path: str, thread_data: ThreadDataState | None) -> str:
    """Resolve and validate a local-sandbox tool path.

    Virtual paths under /mnt/user-data are writable.
    Shared dataset roots under /mnt/datasets/... and skills under /mnt/skills/...
    are read-only and must be explicitly enabled by the caller.
    """
    return _resolve_local_tool_path(path, thread_data, allow_read_only=False)


def _resolve_local_tool_path(
    path: str,
    thread_data: ThreadDataState | None,
    *,
    allow_read_only: bool,
) -> str:
    """Resolve and validate a local-sandbox tool path with optional read-only roots."""
    if thread_data is None:
        raise SandboxRuntimeError("Thread data not available for local sandbox")

    path = normalize_dataset_virtual_path(path)

    writable_mappings = _thread_virtual_to_actual_mappings(thread_data)
    read_only_mappings = _read_only_virtual_to_actual_mappings() if allow_read_only else {}
    all_mappings = {**writable_mappings, **read_only_mappings}
    if not all_mappings:
        raise SandboxRuntimeError("No allowed local sandbox directories configured")

    if not any(path == base or path.startswith(f"{base}/") for base in all_mappings):
        allowed_virtual_roots = ", ".join(sorted(all_mappings))
        raise PermissionError(f"Only paths under these virtual roots are allowed: {allowed_virtual_roots}")

    resolved_path = path
    for virtual_base, actual_base in sorted(all_mappings.items(), key=lambda item: len(item[0]), reverse=True):
        if path == virtual_base:
            resolved_path = actual_base
            break
        if path.startswith(f"{virtual_base}/"):
            rest = path[len(virtual_base) :].lstrip("/")
            resolved_path = str(Path(actual_base) / rest) if rest else actual_base
            break

    resolved = Path(resolved_path).resolve()
    allowed_roots = [Path(actual).resolve() for actual in all_mappings.values()]

    if not allowed_roots:
        raise SandboxRuntimeError("No allowed local sandbox directories configured")

    for root in allowed_roots:
        try:
            resolved.relative_to(root)
            return str(resolved)
        except ValueError:
            continue

    raise PermissionError("Access denied: path traversal detected")


def validate_local_bash_command_paths(command: str, thread_data: ThreadDataState | None) -> None:
    """Validate absolute paths in local-sandbox bash commands.

    In local mode, commands may use virtual paths under /mnt/user-data for
    per-thread data access, /mnt/datasets for built-in shared datasets, and
    /mnt/skills for read-only skill files.
    A small allowlist of common system path prefixes is kept for executable
    and device references (e.g. /bin/sh, /dev/null).
    """
    if thread_data is None:
        raise SandboxRuntimeError("Thread data not available for local sandbox")

    command = normalize_dataset_virtual_paths_in_command(command)
    unsafe_paths: list[str] = []

    for absolute_path in _ABSOLUTE_PATH_PATTERN.findall(command):
        if absolute_path == VIRTUAL_PATH_PREFIX or absolute_path.startswith(f"{VIRTUAL_PATH_PREFIX}/"):
            continue
        if absolute_path == _DATASETS_VIRTUAL_PREFIX or absolute_path.startswith(f"{_DATASETS_VIRTUAL_PREFIX}/"):
            continue
        if absolute_path == _SKILLS_VIRTUAL_PREFIX or absolute_path.startswith(f"{_SKILLS_VIRTUAL_PREFIX}/"):
            continue

        if any(
            absolute_path == prefix.rstrip("/") or absolute_path.startswith(prefix)
            for prefix in _LOCAL_BASH_SYSTEM_PATH_PREFIXES
        ):
            continue

        unsafe_paths.append(absolute_path)

    if unsafe_paths:
        unsafe = ", ".join(sorted(dict.fromkeys(unsafe_paths)))
        raise PermissionError(
            f"Unsafe absolute paths in command: {unsafe}. Use paths under {VIRTUAL_PATH_PREFIX} "
            f"or {_DATASETS_VIRTUAL_PREFIX} or {_SKILLS_VIRTUAL_PREFIX}"
        )


def replace_virtual_paths_in_command(command: str, thread_data: ThreadDataState | None) -> str:
    """Replace all virtual /mnt/user-data paths in a command string.

    Args:
        command: The command string that may contain virtual paths.
        thread_data: The thread data containing actual paths.

    Returns:
        The command with all virtual paths replaced.
    """
    command = normalize_dataset_virtual_paths_in_command(command)

    if VIRTUAL_PATH_PREFIX not in command and "/mnt/datasets/" not in command:
        return command

    if thread_data is None:
        return command

    # Pattern to match /mnt/user-data followed by path characters
    pattern = re.compile(rf"{re.escape(VIRTUAL_PATH_PREFIX)}(/[^\s\"';&|<>()]*)?")

    def replace_match(match: re.Match) -> str:
        full_path = match.group(0)
        return replace_virtual_path(full_path, thread_data)

    return pattern.sub(replace_match, command)


def get_thread_data(runtime: ToolRuntime[ContextT, ThreadState] | None) -> ThreadDataState | None:
    """Extract thread_data from runtime state."""
    if runtime is None:
        return None
    if runtime.state is None:
        return None
    return runtime.state.get("thread_data")


def is_local_sandbox(runtime: ToolRuntime[ContextT, ThreadState] | None) -> bool:
    """Check if the current sandbox is a local sandbox.

    Path replacement is only needed for local sandbox since aio sandbox
    already has /mnt/user-data mounted in the container.
    """
    if runtime is None:
        return False
    if runtime.state is None:
        return False
    sandbox_state = runtime.state.get("sandbox")
    if sandbox_state is None:
        return False
    return sandbox_state.get("sandbox_id") == "local"


def sandbox_from_runtime(runtime: ToolRuntime[ContextT, ThreadState] | None = None) -> Sandbox:
    """Extract sandbox instance from tool runtime.

    DEPRECATED: Use ensure_sandbox_initialized() for lazy initialization support.
    This function assumes sandbox is already initialized and will raise error if not.

    Raises:
        SandboxRuntimeError: If runtime is not available or sandbox state is missing.
        SandboxNotFoundError: If sandbox with the given ID cannot be found.
    """
    if runtime is None:
        raise SandboxRuntimeError("Tool runtime not available")
    if runtime.state is None:
        raise SandboxRuntimeError("Tool runtime state not available")
    sandbox_state = runtime.state.get("sandbox")
    if sandbox_state is None:
        raise SandboxRuntimeError("Sandbox state not initialized in runtime")
    sandbox_id = sandbox_state.get("sandbox_id")
    if sandbox_id is None:
        raise SandboxRuntimeError("Sandbox ID not found in state")
    sandbox = get_sandbox_provider().get(sandbox_id)
    if sandbox is None:
        raise SandboxNotFoundError(f"Sandbox with ID '{sandbox_id}' not found", sandbox_id=sandbox_id)

    runtime.context["sandbox_id"] = sandbox_id  # Ensure sandbox_id is in context for downstream use
    return sandbox


def ensure_sandbox_initialized(runtime: ToolRuntime[ContextT, ThreadState] | None = None) -> Sandbox:
    """Ensure sandbox is initialized, acquiring lazily if needed.

    On first call, acquires a sandbox from the provider and stores it in runtime state.
    Subsequent calls return the existing sandbox.

    Thread-safety is guaranteed by the provider's internal locking mechanism.

    Args:
        runtime: Tool runtime containing state and context.

    Returns:
        Initialized sandbox instance.

    Raises:
        SandboxRuntimeError: If runtime is not available or thread_id is missing.
        SandboxNotFoundError: If sandbox acquisition fails.
    """
    if runtime is None:
        raise SandboxRuntimeError("Tool runtime not available")

    if runtime.state is None:
        raise SandboxRuntimeError("Tool runtime state not available")

    # Check if sandbox already exists in state
    sandbox_state = runtime.state.get("sandbox")
    if sandbox_state is not None:
        sandbox_id = sandbox_state.get("sandbox_id")
        if sandbox_id is not None:
            sandbox = get_sandbox_provider().get(sandbox_id)
            if sandbox is not None:
                runtime.context["sandbox_id"] = sandbox_id  # Ensure sandbox_id is in context for releasing in after_agent
                return sandbox
            # Sandbox was released, fall through to acquire new one

    # Lazy acquisition: get thread_id and acquire sandbox
    thread_id = runtime.context.get("thread_id")
    if thread_id is None:
        raise SandboxRuntimeError("Thread ID not available in runtime context")

    provider = get_sandbox_provider()
    sandbox_id = provider.acquire(thread_id)

    # Update runtime state - this persists across tool calls
    runtime.state["sandbox"] = {"sandbox_id": sandbox_id}

    # Retrieve and return the sandbox
    sandbox = provider.get(sandbox_id)
    if sandbox is None:
        raise SandboxNotFoundError("Sandbox not found after acquisition", sandbox_id=sandbox_id)

    runtime.context["sandbox_id"] = sandbox_id  # Ensure sandbox_id is in context for releasing in after_agent
    return sandbox


def ensure_thread_directories_exist(runtime: ToolRuntime[ContextT, ThreadState] | None) -> None:
    """Ensure thread data directories (workspace, uploads, outputs) exist.

    This function is called lazily when any sandbox tool is first used.
    For local sandbox, it creates the directories on the filesystem.
    For other sandboxes (like aio), directories are already mounted in the container.

    Args:
        runtime: Tool runtime containing state and context.
    """
    if runtime is None:
        return

    # Only create directories for local sandbox
    if not is_local_sandbox(runtime):
        return

    thread_data = get_thread_data(runtime)
    if thread_data is None:
        return

    # Check if directories have already been created
    if runtime.state.get("thread_directories_created"):
        return

    # Create the three directories
    import os

    for key in ["workspace_path", "uploads_path", "outputs_path"]:
        path = thread_data.get(key)
        if path:
            os.makedirs(path, exist_ok=True)

    # Mark as created to avoid redundant operations
    runtime.state["thread_directories_created"] = True


@tool("bash", parse_docstring=True)
def bash_tool(runtime: ToolRuntime[ContextT, ThreadState], description: str, command: str) -> str:
    """Execute a bash command in a Linux environment.


    - Use `python` to run Python code.
    - Prefer a thread-local virtual environment in `/mnt/user-data/workspace/.venv`.
    - Use `python -m pip` (inside the virtual environment) to install Python packages.

    Args:
        description: 简体中文动作摘要，例如“计算均值”。这是独立的JSON参数，不得拼入command字符串。
        command: Raw bash command to execute. Pass description and command as separate JSON fields, e.g. {"description":"计算均值","command":"python3 -c 'print((100+300)/2)'"}. Never embed parameter names or a command= wrapper in this string. Use absolute paths for files and directories.
    """
    try:
        sandbox = ensure_sandbox_initialized(runtime)
        ensure_thread_directories_exist(runtime)
        thread_data = get_thread_data(runtime)
        if is_local_sandbox(runtime):
            command = normalize_dataset_virtual_paths_in_command(command)
            validate_local_bash_command_paths(command, thread_data)
            command = replace_virtual_paths_in_command(command, thread_data)
            output = sandbox.execute_command(command)
            return mask_local_paths_in_output(output, thread_data)

        output = sandbox.execute_command(command)
        if _is_sandbox_connection_error(output):
            sandbox_state = runtime.state.get("sandbox") if runtime.state is not None else None
            sandbox_id = sandbox_state.get("sandbox_id") if sandbox_state else None
            if sandbox_id:
                _invalidate_runtime_sandbox(runtime, sandbox_id)
                sandbox = ensure_sandbox_initialized(runtime)
                output = sandbox.execute_command(command)
        return output
    except SandboxError as e:
        return f"Error: {e}"
    except PermissionError as e:
        return f"Error: {e}"
    except Exception as e:
        return f"Error: Unexpected error executing command: {type(e).__name__}: {e}"


@tool("ls", parse_docstring=True)
def ls_tool(runtime: ToolRuntime[ContextT, ThreadState], description: str, path: str) -> str:
    """List the contents of a directory up to 2 levels deep in tree format.

    Args:
        description: 中文动作摘要。必须用简体中文简要说明本次列目录的目的，例如“查看输出目录中的分析结果文件”“检查 Skill 目录结构”。不要使用英文句子，不要写入完整路径或原始日志。ALWAYS PROVIDE THIS PARAMETER FIRST.
        path: The **absolute** path to the directory to list.
    """
    try:
        sandbox = ensure_sandbox_initialized(runtime)
        ensure_thread_directories_exist(runtime)
        requested_path = path
        if is_local_sandbox(runtime):
            thread_data = get_thread_data(runtime)
            path = _resolve_local_tool_path(path, thread_data, allow_read_only=True)
        children = sandbox.list_dir(path)
        if not children:
            return "(empty)"
        return "\n".join(children)
    except SandboxError as e:
        return f"Error: {e}"
    except FileNotFoundError:
        return f"Error: Directory not found: {requested_path}"
    except PermissionError:
        return f"Error: Permission denied: {requested_path}"
    except Exception as e:
        return f"Error: Unexpected error listing directory: {type(e).__name__}: {e}"


@tool("read_file", parse_docstring=True)
def read_file_tool(
    runtime: ToolRuntime[ContextT, ThreadState],
    description: str,
    path: str,
    start_line: int | None = None,
    end_line: int | None = None,
) -> str:
    """Read the contents of a text file. Use this to examine source code, configuration files, logs, or any text-based file.

    Args:
        description: 中文动作摘要。必须用简体中文简要说明本次读取文件的目的，例如“读取 Skill 使用说明”“读取筛选结果报告”“查看法规检索结果”。不要使用英文句子，不要写入完整路径或原始日志。ALWAYS PROVIDE THIS PARAMETER FIRST.
        path: The **absolute** path to the file to read.
        start_line: Optional starting line number (1-indexed, inclusive). Use with end_line to read a specific range.
        end_line: Optional ending line number (1-indexed, inclusive). Use with start_line to read a specific range.
    """
    try:
        sandbox = ensure_sandbox_initialized(runtime)
        ensure_thread_directories_exist(runtime)
        requested_path = path
        is_data_file = _is_uploaded_data_file(requested_path) or _is_local_dataset_data_file(requested_path)
        data_file_kind = _data_file_kind(requested_path) if is_data_file else None
        if data_file_kind == "binary":
            return (
                f"Error: Direct read_file access is disabled for binary data files: {requested_path}\n"
                "Use a skill-specific script or bash command to inspect or analyze this file instead."
            )
        if data_file_kind == "text":
            if start_line is None and end_line is None:
                start_line = 1
                end_line = _DEFAULT_DATA_PREVIEW_LINES
            elif start_line is None or end_line is None:
                return (
                    f"Error: Data file previews must specify both start_line and end_line: {requested_path}\n"
                    f"Use a small range of at most {_MAX_DATA_PREVIEW_LINES} lines."
                )
            elif end_line < start_line:
                return f"Error: end_line must be greater than or equal to start_line for {requested_path}"
            elif (end_line - start_line + 1) > _MAX_DATA_PREVIEW_LINES:
                return (
                    f"Error: Data file previews are limited to {_MAX_DATA_PREVIEW_LINES} lines: {requested_path}\n"
                    "Use a smaller line range or analyze the file with a script instead."
                )
        if is_local_sandbox(runtime):
            thread_data = get_thread_data(runtime)
            path = _resolve_local_tool_path(path, thread_data, allow_read_only=True)
        content = sandbox.read_file(path)
        if not content:
            return "(empty)"
        if start_line is not None and end_line is not None:
            lines = content.splitlines()
            content = "\n".join(lines[start_line - 1 : end_line])
            if data_file_kind == "text":
                last_line = min(end_line, len(lines))
                if start_line > len(lines):
                    return f"(no lines at or after line {start_line}; EOF; {len(lines)} total lines in data file {requested_path}; earlier lines are not included)"
                if start_line == 1 and end_line >= len(lines):
                    scope = f"complete file; all {len(lines)} lines returned; EOF; no additional lines to read"
                elif end_line >= len(lines):
                    scope = f"EOF reached; {len(lines)} total lines; earlier lines are not included"
                else:
                    scope = f"partial preview; {len(lines)} total lines; next range starts at line {last_line + 1}"
                return (
                    f"(lines {start_line}-{last_line} from data file {requested_path}; {scope})\n"
                    f"{content}"
                ).strip()
        return content
    except SandboxError as e:
        return f"Error: {e}"
    except FileNotFoundError:
        return f"Error: File not found: {requested_path}"
    except PermissionError:
        return f"Error: Permission denied reading file: {requested_path}"
    except IsADirectoryError:
        return f"Error: Path is a directory, not a file: {requested_path}"
    except Exception as e:
        return f"Error: Unexpected error reading file: {type(e).__name__}: {e}"


@tool("write_file", parse_docstring=True)
def write_file_tool(
    runtime: ToolRuntime[ContextT, ThreadState],
    description: str,
    path: str,
    content: str,
    append: bool = False,
) -> str:
    """Write text content to a file.

    Args:
        description: 中文动作摘要。必须用简体中文简要说明本次写入文件的目的，例如“保存综合分析报告”“写入筛选结果摘要”“保存可视化图表说明”。不要使用英文句子，不要写入完整路径、代码或原始日志。ALWAYS PROVIDE THIS PARAMETER FIRST.
        path: The **absolute** path to the file to write to. ALWAYS PROVIDE THIS PARAMETER SECOND.
        content: The content to write to the file. ALWAYS PROVIDE THIS PARAMETER THIRD.
    """
    try:
        sandbox = ensure_sandbox_initialized(runtime)
        ensure_thread_directories_exist(runtime)
        requested_path = path
        if is_local_sandbox(runtime):
            thread_data = get_thread_data(runtime)
            path = resolve_local_tool_path(path, thread_data)
        sandbox.write_file(path, content, append)
        return "OK"
    except SandboxError as e:
        return f"Error: {e}"
    except PermissionError:
        return f"Error: Permission denied writing to file: {requested_path}"
    except IsADirectoryError:
        return f"Error: Path is a directory, not a file: {requested_path}"
    except OSError as e:
        return f"Error: Failed to write file '{requested_path}': {e}"
    except Exception as e:
        return f"Error: Unexpected error writing file: {type(e).__name__}: {e}"


@tool("str_replace", parse_docstring=True)
def str_replace_tool(
    runtime: ToolRuntime[ContextT, ThreadState],
    description: str,
    path: str,
    old_str: str,
    new_str: str,
    replace_all: bool = False,
) -> str:
    """Replace a substring in a file with another substring.
    If `replace_all` is False (default), the substring to replace must appear **exactly once** in the file.

    Args:
        description: 中文动作摘要。必须用简体中文简要说明本次替换文本的目的，例如“修正配置文件中的接口地址”“更新提示词语言约束”。不要使用英文句子，不要写入完整路径、代码或原始日志。ALWAYS PROVIDE THIS PARAMETER FIRST.
        path: The **absolute** path to the file to replace the substring in. ALWAYS PROVIDE THIS PARAMETER SECOND.
        old_str: The substring to replace. ALWAYS PROVIDE THIS PARAMETER THIRD.
        new_str: The new substring. ALWAYS PROVIDE THIS PARAMETER FOURTH.
        replace_all: Whether to replace all occurrences of the substring. If False, only the first occurrence will be replaced. Default is False.
    """
    try:
        sandbox = ensure_sandbox_initialized(runtime)
        ensure_thread_directories_exist(runtime)
        requested_path = path
        if is_local_sandbox(runtime):
            thread_data = get_thread_data(runtime)
            path = resolve_local_tool_path(path, thread_data)
        content = sandbox.read_file(path)
        if not content:
            return "OK"
        if old_str not in content:
            return f"Error: String to replace not found in file: {requested_path}"
        if replace_all:
            content = content.replace(old_str, new_str)
        else:
            content = content.replace(old_str, new_str, 1)
        sandbox.write_file(path, content)
        return "OK"
    except SandboxError as e:
        return f"Error: {e}"
    except FileNotFoundError:
        return f"Error: File not found: {requested_path}"
    except PermissionError:
        return f"Error: Permission denied accessing file: {requested_path}"
    except Exception as e:
        return f"Error: Unexpected error replacing string: {type(e).__name__}: {e}"
