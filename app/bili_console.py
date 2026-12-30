"""Launch the Bilibili worktree with its own local state and port."""

import os
from pathlib import Path

if __name__ == "__main__":
    os.umask(0o077)
    home = Path.home() / ".vidus3demo-bilibili"
    home.mkdir(mode=0o700, exist_ok=True)
    os.environ["HOME"] = str(home)
    for key in ("CONSOLE_TOKEN_FILE", "CONSOLE_VOICE_DIR"):
        os.environ.pop(key, None)
    os.environ["CONSOLE_PORT"] = "8780"
    import console_server

    raise SystemExit(console_server.main(["--port", "8780"]))
