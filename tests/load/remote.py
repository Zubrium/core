#!/usr/bin/env python3
"""Run the load runner on an explicitly selected SSH host with the same commit."""
import argparse
from pathlib import Path, PurePosixPath
import re
import shlex
import subprocess

ROOT = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", required=True, help="SSH host or user@host")
    parser.add_argument("--checkout", required=True, help="Absolute path of clean remote checkout")
    parser.add_argument("runner_args", nargs=argparse.REMAINDER, help="Arguments after -- for run.py")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.@-]*", args.target):
        parser.error("invalid SSH target")
    if not PurePosixPath(args.checkout).is_absolute():
        parser.error("remote checkout must be absolute")
    runner_args = args.runner_args
    if runner_args[:1] == ["--"]:
        runner_args = runner_args[1:]
    if not runner_args:
        parser.error("provide run.py arguments after --")
    local = subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip()
    if subprocess.check_output(["git", "-C", str(ROOT), "status", "--porcelain", "--untracked-files=normal"], text=True):
        parser.error("commit local tracked changes before a remote run")
    def ssh(command, capture=False):
        return subprocess.run(["ssh", "-T", "--", args.target, command], check=True, text=True,
                              stdout=subprocess.PIPE if capture else None).stdout
    git = "git -C " + shlex.quote(args.checkout)
    remote = ssh(git + " rev-parse HEAD", capture=True).strip()
    if remote != local or ssh(git + " status --porcelain --untracked-files=no", capture=True).strip():
        parser.error("remote checkout must be clean and at the same commit")
    command = "cd " + shlex.quote(args.checkout) + " && " + shlex.join(
        ["python3", "tests/load/run.py", *runner_args])
    ssh(command)


if __name__ == "__main__":
    main()
