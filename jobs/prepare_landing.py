"""Extract the supplied archive without overwriting an existing Landing file."""
import argparse
import hashlib
from pathlib import Path
import zipfile


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def prepare(archive, destination):
    destination = Path(destination).resolve()
    checked = written = 0
    with zipfile.ZipFile(archive) as z:
        for entry in z.infolist():
            if entry.is_dir():
                continue
            target = (destination / entry.filename).resolve()
            if destination not in target.parents:
                raise ValueError("Archive entry outside destination")
            data = z.read(entry)
            if target.exists():
                if sha256(target.read_bytes()) != sha256(data):
                    raise ValueError(f"Existing file differs; not overwritten: {target}")
                checked += 1
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(data)
                written += 1
    print(f"Landing ready: {written} files extracted; {checked} identical files preserved")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--archive", default="data/source/cloud_provider_challenge_dataset_v1.zip")
    p.add_argument("--destination", default="data/raw")
    a = p.parse_args()
    prepare(a.archive, a.destination)
