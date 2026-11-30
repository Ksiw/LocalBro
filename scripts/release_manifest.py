"""Validate the LocalBro release payload and generate website metadata."""

import argparse
import hashlib
import json
import re
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("repository", help="GitHub owner/repository")
    parser.add_argument("tag", help="Release tag such as v0.7.13")
    args = parser.parse_args()
    if not re.fullmatch(r"[\w.-]+/[\w.-]+", args.repository, re.ASCII):
        parser.error("invalid GitHub repository")
    if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", args.tag):
        parser.error("tag must have the form vMAJOR.MINOR.PATCH")
    version = args.tag[1:]
    filenames = {
        "localbro-windows": f"localbro-{version}-x86_64-setup.exe",
        "localbro-debian": f"localbro_{version}_amd64.deb",
        "localbro-armbian": f"localbro_{version}_arm64.deb",
        "localbro-fedora": f"localbro-{version}-1.x86_64.rpm",
        "localbro-arch": f"localbro-{version}-1-x86_64.pkg.tar.zst",
    }
    base = f"https://github.com/{args.repository}/releases/download/{args.tag}"
    downloads = {}
    checksums = []
    for platform, filename in filenames.items():
        path = args.directory / filename
        if not path.is_file() or path.stat().st_size == 0:
            parser.error(f"missing or empty package: {path}")
        with path.open("rb") as package:
            digest = hashlib.file_digest(package, "sha256").hexdigest()
        checksums.append(f"{digest}  {filename}\n")
        downloads[platform] = {
            "filename": filename,
            "url": f"{base}/{filename}",
            "size": path.stat().st_size,
            "sha256": digest,
        }
    manifest = {"name": "localbro", "version": version, "downloads": downloads}
    (args.directory / "release.json").write_text(json.dumps(manifest, indent=2) + "\n")
    (args.directory / "SHA256SUMS").write_text("".join(checksums))


if __name__ == "__main__":
    main()
