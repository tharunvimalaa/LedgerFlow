"""Subprocess helper. Every external command goes through here so tests can substitute it."""

import subprocess


class CommandError(RuntimeError):
    pass


def run(args, timeout=120, check=True, input_text=None, env=None, cwd=None):
    """Run a command, return stdout (str). Raises CommandError on failure or timeout when check is true."""
    try:
        p = subprocess.run(args, capture_output=True, text=True, timeout=timeout, input=input_text, env=env, cwd=cwd)
    except subprocess.TimeoutExpired as e:
        raise CommandError("timed out after %ss: %s" % (timeout, " ".join(map(str, args[:6])))) from e
    except OSError as e:
        raise CommandError("cannot run %s: %s" % (args[0], e)) from e
    if check and p.returncode != 0:
        raise CommandError("%s failed (%d): %s" % (" ".join(map(str, args[:6])), p.returncode, (p.stderr or p.stdout).strip()[:500]))
    return p.stdout
