"""Rebuild the Evidently UI workspace from S3 and hand it to the job user: the whole command of the restore container, whose image has no shell.

It runs ``monitoring.live_restore`` from the reviewed checkout for the bucket in DATA_BUCKET_NAME, and only when that ends with status 0 gives every folder
and file of the workspace to the user that the UI and the drift check run as. A link is given away, never followed. The training image holds it at
/opt/hai/evidently_restore.py and the services stack runs it with ``python -I -B``.
"""

import os
import runpy
import sys

REPOSITORY = "/opt/hai/repo"
WORKSPACE = "/workspace"
USER = 10001
GROUP = 10001

os.chdir(REPOSITORY)
sys.path.insert(0, REPOSITORY)
sys.argv = ["live_restore", "--bucket", os.environ["DATA_BUCKET_NAME"], "--workspace", WORKSPACE]
try:
    runpy.run_module("monitoring.live_restore", run_name="__main__", alter_sys=True)
except SystemExit as ended:
    if ended.code:
        raise
os.chown(WORKSPACE, USER, GROUP)
for folder, names, files in os.walk(WORKSPACE):
    for name in (*names, *files):
        os.chown(os.path.join(folder, name), USER, GROUP, follow_symlinks=False)
