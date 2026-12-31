"""A stand-in ``gh`` for the end-to-end runs: it answers the one read that a render of the GitHub sign-in roles makes, for one synthetic repository, and
refuses every other call. No run reaches GitHub."""

from __future__ import annotations

import json
from pathlib import Path

from scripts.infrastructure.render_project_config import STAND_IN_GITHUB_SUBJECT

REPOSITORY = "example-owner/example-repository"
ORIGIN = f"https://github.com/{REPOSITORY}.git"
ANSWER = {"use_default": True, "use_immutable_subject": True, "sub_claim_prefix": STAND_IN_GITHUB_SUBJECT}


def subject_read(repository: str) -> str:
    """The arguments of the one read, as one line."""
    return f"api --hostname github.com repos/{repository}/actions/oidc/customization/sub"


def write_gh(folder: Path) -> None:
    """Put the stand-in in ``folder``, which a run has on its ``PATH``."""
    program = folder / "gh"
    program.write_text(f"#!/bin/sh\nif [ \"$*\" != '{subject_read(REPOSITORY)}' ]; then exit 1; fi\nprintf '%s' '{json.dumps(ANSWER)}'\n", encoding="utf-8")
    program.chmod(0o700)
