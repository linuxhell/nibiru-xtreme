import unittest

from wait_adm_validation import JOBS, REPO, matching_run, validated_jobs

SHA = "a" * 40


def run():
    return dict(id=10, event="push", head_branch="main", head_sha=SHA,
                workflow_id=20, repository=dict(full_name=REPO),
                head_repository=dict(full_name=REPO),
                path=".github/workflows/release.yml", status="in_progress", conclusion=None)


def jobs():
    return [dict(name=name, status="completed", conclusion="success",
                 steps=[dict(name=step, status="completed", conclusion="success") for step in steps])
            for name, steps in JOBS.items()]


class AdmValidationTests(unittest.TestCase):
    def test_running_release_can_pass_only_after_all_validation_jobs(self):
        self.assertEqual(matching_run([run()], SHA, 20)["id"], 10)
        self.assertTrue(validated_jobs(jobs()))
        self.assertFalse(validated_jobs(jobs()[:-1]))
        pending = jobs()
        pending[0]["status"] = "in_progress"
        self.assertFalse(validated_jobs(pending))
        self.assertIsNone(matching_run([], SHA, 20))

    def test_other_revisions_repositories_and_events_are_rejected(self):
        for key, value in [("head_sha", "b" * 40), ("event", "pull_request"),
                           ("head_branch", "feature"), ("workflow_id", 99),
                           ("path", ".github/workflows/ci.yml"),
                           ("head_repository", dict(full_name="fork/app"))]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                matching_run([dict(run(), **{key: value})], SHA, 20)
        with self.assertRaises(ValueError):
            matching_run([dict(run(), status="completed", conclusion="failure")], SHA, 20)

    def test_failed_skipped_and_ambiguous_validation_is_rejected(self):
        for index in range(len(JOBS)):
            for conclusion in ["failure", "skipped", "cancelled"]:
                invalid = jobs()
                invalid[index]["conclusion"] = conclusion
                with self.subTest(index=index, conclusion=conclusion), self.assertRaises(ValueError):
                    validated_jobs(invalid)
            invalid = jobs()
            invalid[index]["steps"][0]["conclusion"] = "skipped"
            with self.assertRaises(ValueError):
                validated_jobs(invalid)
        with self.assertRaises(ValueError):
            validated_jobs(jobs() + [jobs()[0]])


if __name__ == "__main__":
    unittest.main()
