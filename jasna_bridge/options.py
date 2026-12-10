"""Jasna's command-line options as data, read from `jasna --help`.

The jasna-batch plugin's preset builder draws its form from this, so a new
Jasna's options show up there without a plugin release. `jasna --help` is
argparse's: a usage block, then groups ("Restoration:") of options, each an
invocation ("--codec {hevc,h264}", "--fp16, --no-fp16", "--cq CQ") with its
help beside or under it, the default in "(default: ...)".
"""
from __future__ import annotations

import os
import re
import subprocess
import threading

_GROUP_RE = re.compile(r"^(\S.*):\s*$")
# "  --flag ARGS   help" or "  --flag ARGS" (help on the next lines)
_OPTION_RE = re.compile(r"^  (-[^\s,].*?)(?:\s{2,}(\S.*))?$")
_HELP_RE = re.compile(r"^\s{4,}(\S.*)$")
_DEFAULT_RE = re.compile(r"\(default:\s*(.*?)\)\s*$")
_DEFAULT_WORD_RE = re.compile(r"\bDefault:\s*([\w.+-]+)\.?\s*$")
_NUMBER_RE = re.compile(r"^-?\d+(\.\d+)?$")


def _option(invocation: str) -> dict | None:
    """One option from its invocation text, without help yet."""
    names: list[str] = []
    arg = ""
    for part in invocation.split(", "):
        bits = part.strip().split(None, 1)
        if not bits or not bits[0].startswith("-"):
            return None
        names.append(bits[0])
        if len(bits) > 1:
            arg = bits[1].strip()
    long_names = [n for n in names if n.startswith("--")]
    flag = long_names[0] if long_names else names[0]
    opt: dict = {"flag": flag}
    if len(long_names) == 2 and long_names[1] == "--no-" + flag[2:]:
        opt["kind"] = "bool"   # argparse.BooleanOptionalAction
    elif arg.startswith("{") and arg.endswith("}"):
        opt["kind"] = "choice"
        opt["choices"] = [c for c in arg[1:-1].split(",") if c]
    elif arg:
        opt["kind"] = "value"
        opt["metavar"] = arg
    else:
        opt["kind"] = "flag"   # store_true
    if len(names) > 1 and opt["kind"] != "bool":
        opt["aliases"] = [n for n in names if n != flag]
    return opt


def _finish(opt: dict, help_lines: list[str]) -> dict:
    text = " ".join(help_lines).strip()
    # argparse breaks long words at the margin ("--post-export- action")
    text = re.sub(r"(\w-) (?=\w)", r"\1", text)
    default = None
    m = _DEFAULT_RE.search(text)
    if m:
        default = m.group(1).strip()
        text = text[:m.start()].rstrip()
    else:
        m = _DEFAULT_WORD_RE.search(text)
        if m:
            default = m.group(1)
    if default is not None:
        if opt["kind"] == "bool":
            opt["default"] = default == "True"
        elif default not in ("None", ""):
            opt["default"] = default
    if opt["kind"] == "value" and _NUMBER_RE.match(str(opt.get("default", ""))):
        opt["number"] = True
    opt["help"] = text
    return opt


def parse_help(text: str) -> list[dict]:
    """[{"title": group, "options": [{flag, kind, help, ...}]}] from
    `jasna --help`, in its order. kind: bool (--x / --no-x, default
    True/False), choice (choices), value (metavar; number when the default
    is one), flag (bare switch)."""
    groups: list[dict] = []
    group: dict | None = None
    opt: dict | None = None
    help_lines: list[str] = []

    def close():
        nonlocal opt, help_lines
        if opt is not None and group is not None:
            group["options"].append(_finish(opt, help_lines))
        opt, help_lines = None, []

    for line in (text or "").splitlines():
        line = line.rstrip()
        m = _GROUP_RE.match(line)
        if m and not line.startswith("usage:"):
            close()
            group = {"title": "General" if m.group(1) in ("options", "optional arguments") else m.group(1),
                     "options": []}
            groups.append(group)
            continue
        if group is None:
            continue   # the usage block
        m = _OPTION_RE.match(line)
        if m:
            close()
            opt = _option(m.group(1))
            help_lines = [m.group(2)] if m.group(2) else []
            continue
        m = _HELP_RE.match(line)
        if m and opt is not None:
            help_lines.append(m.group(1))
            continue
        if line.strip():
            close()
    close()
    return [g for g in groups if g["options"]]


class OptionsReader:
    """`jasna --help` of the configured binary, parsed once per binary file
    (a new Jasna in place, or a re-pointed symlink, is read again)."""

    def __init__(self, binary: str, version=lambda: ""):
        self.binary = binary
        self.version = version
        self._lock = threading.Lock()
        self._key = None
        self._groups: list[dict] | None = None

    def _key_now(self):
        real = os.path.realpath(self.binary)
        try:
            return real, os.stat(real).st_mtime
        except OSError:
            return real, None

    def read(self, timeout: float = 120.0) -> dict:
        if not self.binary:
            raise OSError("no Jasna binary configured (jasna.binary)")
        with self._lock:
            key = self._key_now()
            if self._groups is None or key != self._key:
                cwd = os.path.dirname(os.path.abspath(self.binary)) or None
                out = subprocess.run([self.binary, "--help"], capture_output=True, text=True, timeout=timeout,
                                     stdin=subprocess.DEVNULL, cwd=cwd)
                groups = parse_help(out.stdout or "")
                if not groups:
                    raise OSError(f"`{self.binary} --help` listed no options (exit {out.returncode})")
                self._groups, self._key = groups, key
            return {"version": self.version(), "groups": self._groups}
