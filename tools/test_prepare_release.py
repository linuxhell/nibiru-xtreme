import hashlib
import io
import unittest
import zipfile

from prepare_release import (
    AUDIT, COMMON, LINUX, PLATFORMS, artifact_for, check_jobs, entries,
    trusted_run, verified_binary,
)

REPO = "owner/engine"
SHA = "a" * 40


def run():
    return dict(id=20, event="push", head_branch="main", head_sha=SHA,
                workflow_id=10, repository=dict(id=1, full_name=REPO),
                head_repository=dict(id=1, full_name=REPO),
                path=".github/workflows/ci.yml", status="completed", conclusion="success")


def job(name, steps):
    return dict(name=name, status="completed", conclusion="success",
                steps=[dict(name=s, status="completed", conclusion="success") for s in steps])


def jobs():
    return [job(name, COMMON | (LINUX if platform == "linux-x64" else set()))
            for platform, name in PLATFORMS.items()] + [job("audit / audit", {AUDIT})]


def archive(name="nibiru-xtreme", data=b"verified"):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(name, data)
    return buf.getvalue()


def digest(raw):
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def artifact():
    raw = archive()
    return dict(id=30, name="nibiru-linux-x64", expired=False,
                size_in_bytes=len(raw), digest=digest(raw),
                workflow_run=dict(id=20, head_sha=SHA, head_branch="main",
                                  repository_id=1, head_repository_id=1))


class ReleaseGuardTests(unittest.TestCase):
    def test_valid(self):
        selected = trusted_run([run()], REPO, SHA, 10, 20)
        check_jobs(jobs())
        item = artifact_for([artifact()], "linux-x64", selected)
        self.assertEqual(verified_binary(archive(), item["digest"], "nibiru-xtreme"), b"verified")

    def test_wrong_or_failed_runs(self):
        for key, value in [
            ("event", "pull_request"), ("head_branch", "feature"),
            ("head_sha", "b" * 40), ("workflow_id", 99),
            ("head_repository", dict(id=2, full_name="fork/engine")),
            ("status", "in_progress"), ("conclusion", "failure"),
        ]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                trusted_run([dict(run(), **{key: value})], REPO, SHA, 10)
        with self.assertRaises(ValueError):
            trusted_run([run(), dict(run(), id=21, status="in_progress")], REPO, SHA, 10)
        with self.assertRaises(ValueError):
            trusted_run([run()], REPO, SHA, 10, 19)

    def test_missing_audit_or_skipped_steps(self):
        with self.assertRaises(ValueError):
            check_jobs(jobs()[:-1])
        for index in range(len(jobs())):
            invalid = jobs()
            invalid[index]["steps"][0]["conclusion"] = "skipped"
            with self.subTest(index=index), self.assertRaises(ValueError):
                check_jobs(invalid)

    def test_invalid_artifacts(self):
        good = artifact()
        for bad in [[], [good, good], [dict(good, expired=True)],
                    [dict(good, digest=None)],
                    [dict(good, workflow_run=dict(good["workflow_run"], id=99))],
                    [dict(good, workflow_run=dict(good["workflow_run"], head_sha="b" * 40))]]:
            with self.assertRaises(ValueError):
                artifact_for(bad, "linux-x64", run())

    def test_archive_integrity(self):
        with self.assertRaises(ValueError):
            verified_binary(archive(), "sha256:" + "0" * 64, "nibiru-xtreme")
        for name in ("../nibiru-xtreme", "other", "nested/nibiru-xtreme"):
            raw = archive(name)
            with self.assertRaises(ValueError):
                verified_binary(raw, digest(raw), "nibiru-xtreme")
        raw = archive(data=b"")
        with self.assertRaises(ValueError):
            verified_binary(raw, digest(raw), "nibiru-xtreme")

    def test_partial_api_response(self):
        with self.assertRaises(ValueError):
            entries(dict(total_count=2, jobs=[{}]), "jobs")


if __name__ == "__main__":
    unittest.main()
