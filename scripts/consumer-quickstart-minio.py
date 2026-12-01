#!/usr/bin/env python3
"""Run the README consumer verbatim against an existing loopback MinIO."""

import os
import re
import subprocess
import tempfile
from pathlib import Path
from urllib.parse import urlparse


ROOT = Path(__file__).resolve().parents[1]
README = (ROOT / "README.md").read_text()


def read_example(name: str) -> str:
    marker = f"<!-- consumer-quickstart:{name} -->"
    pattern = re.escape(marker) + r"\s*```[^\n]*\n(.*?)\n```"
    match = re.search(pattern, README, re.DOTALL)
    if not match:
        raise SystemExit(f"README quick-start block not found: {name}")
    return match.group(1) + "\n"


def main() -> None:
    access = os.environ.get("MINIO_ACCESS_KEY_ID")
    secret = os.environ.get("MINIO_SECRET_ACCESS_KEY")
    if not access or not secret:
        raise SystemExit("set MINIO_ACCESS_KEY_ID and MINIO_SECRET_ACCESS_KEY for local MinIO")

    endpoint = os.environ.get("S3_ENDPOINT", "http://localhost:9000")
    parsed = urlparse(endpoint)
    if parsed.scheme != "http" or parsed.hostname not in {"localhost", "127.0.0.1", "::1"}:
        raise SystemExit("acceptance endpoint must be HTTP on localhost or a loopback address")

    env = os.environ.copy()
    # Credentials are explicitly sourced from the local MinIO test setup only.
    for name in (
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_SECURITY_TOKEN",
        "AWS_PROFILE",
    ):
        env.pop(name, None)
    env.update(
        AWS_ACCESS_KEY_ID=access,
        AWS_SECRET_ACCESS_KEY=secret,
        AWS_REGION="us-east-1",
        S3_BUCKET=os.environ.get("S3_BUCKET", "rust-s3"),
        S3_ENDPOINT=endpoint,
    )
    env.setdefault("CARGO_TARGET_DIR", str(ROOT / "target"))

    with tempfile.TemporaryDirectory(prefix="rust-s3-consumer-") as temp:
        project = Path(temp)
        (project / "src").mkdir()
        (project / "Cargo.toml").write_text(read_example("manifest"))
        (project / "src" / "main.rs").write_text(read_example("main"))
        patch = f'patch.crates-io.rust-s3.path="{ROOT / "s3"}"'
        subprocess.run(
            [
                "cargo",
                "run",
                "--manifest-path",
                str(project / "Cargo.toml"),
                "--config",
                patch,
            ],
            cwd=project,
            env=env,
            check=True,
        )


if __name__ == "__main__":
    main()
