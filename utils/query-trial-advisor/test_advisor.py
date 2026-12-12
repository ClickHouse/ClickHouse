import unittest
from advisor import advise


def trial(case="a", baseline=100, candidate=80, memory=10, digest="a" * 64):
    return dict(case=case, baseline_us=baseline, candidate_us=candidate,
                candidate_peak_bytes=memory, baseline_digest="a" * 64,
                candidate_digest=digest)


class AdvisorTest(unittest.TestCase):
    def test_matched_trials(self):
        self.assertEqual(advise(["a", "b"], [trial(), trial("b", candidate=70)], 20),
                         dict(action="propose_canary", reason="matched_trials",
                              median_gain_bps="2500", requires_approval=True))

    def test_rejections(self):
        for cases, rows, reason in [
            (["a", "b"], [trial()], "incomplete_trials"),
            (["a", "b"], [trial(), trial()], "unexpected_or_duplicate_case"),
            (["a"], [trial("b")], "unexpected_or_duplicate_case"),
            (["a"], [trial(digest="b" * 64)], "result_mismatch"),
            (["a"], [trial(memory=21)], "memory_limit"),
            (["a"], [trial(candidate=106)], "case_regression"),
            (["a"], [trial(candidate=95)], "insufficient_gain"),
            (["a"], [trial(baseline=0)], "invalid_trial"),
            (["a"], [trial(candidate=True)], "invalid_trial"),
        ]:
            with self.subTest(reason=reason):
                self.assertEqual(advise(cases, rows, 20)["reason"], reason)

    def test_invalid_manifest(self):
        with self.assertRaises(ValueError):
            advise(["a", "a"], [trial(), trial()], 20)

    def test_exact_threshold(self):
        self.assertEqual(advise(["a"], [trial(candidate=90)], 20)["action"],
                         "propose_canary")


if __name__ == "__main__":
    unittest.main()
