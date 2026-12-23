"""Configure and launch the private tunnel using a protected runtime key file."""
import argparse
import os
import socket
import time
from pathlib import Path
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("configure", "run", "doctor"))
    args = parser.parse_args()
    os.umask(0o077)
    program = Path(__file__).resolve().parent
    config = Path.home() / ".config/mesh-telemetry"
    profile_dir = config / "mcp-tunnel"
    profile_dir.mkdir(mode=0o700, exist_ok=True)
    binary = program / "tunnel-client"
    env = os.environ.copy()
    for var in ("OPENAI_API_KEY", "OPENAI_ADMIN_KEY", "CONTROL_PLANE_API_KEY"):
        env.pop(var, None)
    if args.command == "configure":
        tunnel_id = (config / "mcp-tunnel-id").read_text().strip()
        if not tunnel_id.startswith("tunnel_"):
            parser.exit(2, "Invalid tunnel ID.\n")
        command = [
            str(binary), "init", "--sample", "sample_mcp_remote_no_auth",
            "--profile", "meshcore", "--profile-dir", str(profile_dir),
            "--tunnel-id", tunnel_id, "--mcp-server-url", "http://127.0.0.1:8777/mcp",
            "--health-listen-addr", "127.0.0.1:8778",
        ]
        subprocess.run(command, check=True, env=env)
        return
    key_file = config / "mcp-tunnel.token"
    if key_file.stat().st_mode & 0o077:
        parser.exit(2, "Tunnel runtime key file must be private.\n")
    key = key_file.read_text().strip()
    if not key or key.startswith("sk-admin-"):
        parser.exit(2, "A restricted runtime key is required.\n")
    env["CONTROL_PLANE_API_KEY"] = key
    command = [str(binary), args.command, "--profile", "meshcore", "--profile-dir", str(profile_dir)]
    if args.command == "doctor":
        command.extend(["--explain", "--json"])
    else:
        # systemd's Type=simple MCP unit is considered started before uvicorn listens.
        # Wait before tunnel-client performs its one-time startup catalog discovery.
        for attempt in range(30):
            try:
                with socket.create_connection(("127.0.0.1", 8777), timeout=1):
                    break
            except OSError:
                time.sleep(1)
        else:
            parser.exit(1, "Local MCP server did not start.\n")
    os.execve(binary, command, env)


if __name__ == "__main__":
    main()
