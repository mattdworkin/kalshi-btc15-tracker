import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).parent.parent
TRACKER, DASHBOARD, SYNC = (f"kalshi-btc15-{n}.service"
                            for n in ("tracker", "dashboard", "sync"))

# Logs its arguments. A unit is active once restarted; FAIL names one that
# can't be.
SYSTEMCTL = """#!/bin/sh
echo "$*" >> "$TMP/calls"
for unit; do :; done
case $1 in
is-active) [ -e "$TMP/active-$unit" ] ;;
restart) [ "$unit" != "${FAIL:-}" ] && touch "$TMP/active-$unit" ;;
esac
"""


class Install(unittest.TestCase):
    """Runs install.sh on a copy of the repo, with stub system commands."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.root = self.tmp / "repo"
        shutil.copytree(REPO / "deploy", self.root / "deploy")
        (self.root / "data").mkdir()
        (self.root / "tracker.py").write_text("# code\n")
        self.units = self.tmp / "units"
        for d in ("bin", "units"):
            (self.tmp / d).mkdir()
        for name, text in {"id": "#!/bin/sh\necho 0\n",
                           "sleep": "#!/bin/sh\n",
                           "python3": "#!/bin/sh\necho venv >> \"$TMP/calls\"\n"
                                      "exit 1\n",
                           "systemctl": SYSTEMCTL}.items():
            path = self.tmp / "bin" / name
            path.write_text(text)
            path.chmod(0o755)

    def install(self, **env):
        """Returns (exit status, the calls made)."""
        calls = self.tmp / "calls"
        calls.write_text("")
        done = subprocess.run(
            ["sh", str(self.root / "deploy" / "install.sh")],
            env={"PATH": f"{self.tmp / 'bin'}:{os.environ['PATH']}",
                 "TMP": str(self.tmp), "UNIT_DIR": str(self.units),
                 "STAMP_DIR": str(self.tmp / "stamps"), **env},
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30)
        return done.returncode, calls.read_text().splitlines()

    def restarts(self, calls):
        return [c.split()[1] for c in calls if c.startswith("restart ")]

    def test_installs_and_starts(self):
        status, calls = self.install()
        self.assertEqual(status, 0)
        self.assertEqual(self.restarts(calls), [TRACKER, DASHBOARD])
        self.assertIn(f"enable {TRACKER}", calls)
        self.assertEqual((self.units / TRACKER).read_text(),
                         (REPO / "deploy" / TRACKER).read_text())

    def test_rerun_leaves_healthy_services_alone(self):
        self.install()
        status, calls = self.install()
        self.assertEqual((status, self.restarts(calls)), (0, []))

    def test_rerun_restarts_what_stopped_or_changed(self):
        self.install()
        (self.tmp / f"active-{TRACKER}").unlink()
        self.assertEqual(self.restarts(self.install()[1]), [TRACKER])
        (self.root / "tracker.py").write_text("# new code\n")
        self.assertEqual(self.restarts(self.install()[1]),
                         [TRACKER, DASHBOARD])

    def test_one_failure_does_not_stop_the_rest(self):
        status, calls = self.install(FAIL=TRACKER)
        self.assertNotEqual(status, 0)
        self.assertEqual(self.restarts(calls), [TRACKER, DASHBOARD])

    def test_disabled_marker(self):
        (self.root / "data" / "collector.disabled").touch()
        status, calls = self.install()
        self.assertEqual((status, self.restarts(calls)), (0, [DASHBOARD]))

    def test_collector_starts_before_the_sync_is_set_up(self):
        (self.root / "data" / "sync.env").write_text("DATABASE_URL=x\n")
        status, calls = self.install()  # can't make .venv
        self.assertNotEqual(status, 0)
        self.assertEqual(self.restarts(calls), [TRACKER, DASHBOARD])
        self.assertGreater(calls.index("venv"),
                           calls.index(f"restart {DASHBOARD}"))


class Units(unittest.TestCase):
    def test_never_give_up(self):
        for name in (TRACKER, DASHBOARD, SYNC):
            lines = (REPO / "deploy" / name).read_text().splitlines()
            service = lines.index("[Service]")
            # In [Service] systemd would ignore it.
            self.assertIn("StartLimitIntervalSec=0", lines[:service], name)
            self.assertIn("Restart=always", lines[service:], name)
            self.assertFalse([x for x in lines if x.startswith(
                ("RestartPreventExitStatus", "StartLimitBurst"))], name)


if __name__ == "__main__":
    unittest.main()
