#!/usr/bin/env python3
"""Install the pinned Apache JMeter distribution in a new directory."""
import hashlib
from pathlib import Path
import subprocess
import sys
import tarfile

VERSION = "5.6.3"
SHA512 = "5978a1a35edb5a7d428e270564ff49d2b1b257a65e17a759d259a9283fc17093e522fe46f474a043864aea6910683486340706d745fcdf3db1505fd71e689083"


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: install-jmeter.py NEW_DIRECTORY")
    target = Path(sys.argv[1]).resolve()
    target.mkdir(mode=0o700, parents=False, exist_ok=False)
    archive = target / "jmeter.tgz"
    subprocess.run(["curl", "--fail", "--location", "--retry", "3", "--output", str(archive),
                    f"https://downloads.apache.org/jmeter/binaries/apache-jmeter-{VERSION}.tgz"], check=True)
    with archive.open("rb") as stream:
        if hashlib.file_digest(stream, "sha512").hexdigest() != SHA512:
            raise SystemExit("JMeter SHA-512 mismatch")
    with tarfile.open(archive) as package:
        package.extractall(target, filter="data")
    archive.unlink()
    print(target / f"apache-jmeter-{VERSION}/bin/jmeter")


if __name__ == "__main__":
    main()
