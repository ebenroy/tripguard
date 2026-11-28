"""Copy shared/tg_kafka.py into every Python app folder (each Condense app must be self-contained)."""
import pathlib
import shutil

root = pathlib.Path(__file__).resolve().parents[1]
src = root / "shared" / "tg_kafka.py"
for app in (root / "apps").iterdir():
    if (app / "app.py").exists():
        shutil.copy(src, app / "tg_kafka.py")
        print("synced", app.name)

# the live dashboard serves the same page as the replay viewer (live mode when no data is embedded)
shutil.copy(root / "tools" / "replay_template.html", root / "apps" / "tg-dashboard" / "index.html")
print("synced tg-dashboard/index.html")
