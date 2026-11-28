"""Copy shared/tg_kafka.py into every Python app folder (each Condense app must be self-contained)."""
import pathlib
import shutil

root = pathlib.Path(__file__).resolve().parents[1]
src = root / "shared" / "tg_kafka.py"
for app in (root / "apps").iterdir():
    if (app / "app.py").exists():
        shutil.copy(src, app / "tg_kafka.py")
        print("synced", app.name)
