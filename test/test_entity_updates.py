"""
WorkspaceManager.update_entity_attributes when Rawls refuses an update over a
concurrent modification of the entity. No workspace is contacted: the two calls
that reach Terra, and the waits, are replaced.

  python -m unittest discover test        (from the repository's root)
"""
import contextlib
import io
import unittest
from unittest import mock

import pandas as pd
import requests

import dalmatian.wmanager as wmanager
from dalmatian.core import APIException


def response(status_code, text=""):
    r = requests.Response()
    r.status_code = status_code
    r._content = text.encode()
    return r


def conflict():
    return response(500, (
        '{"causes":[],"exceptionClass":"class org.broadinstitute.dsde.rawls.RawlsConcurrentModificationException",'
        '"message":"Detected concurrent modifications to entity pair/p1. Expected 4; got 5. '
        'Please retry this operation.","source":"rawls","statusCode":500}'))


class UpdateEntityAttributes(unittest.TestCase):
    ATTRS = pd.DataFrame({"sv_vcf": ["gs://b/p1.vcf"], "sv_count": [12]}, index=["p1"], dtype=object)

    def run_update(self, batch, single=()):
        """
        Run the update with the batch endpoint answering `batch`, in turn, and the
        per-entity endpoint `single`. Returns (the batch calls, the per-entity calls,
        the waits, what was printed, what went to stderr, the exception raised if any).
        """
        wm = wmanager.WorkspaceManager("namespace/workspace")
        out, err, raised = io.StringIO(), io.StringIO(), None
        with mock.patch.object(wmanager, "_batch_update_entities", side_effect=list(batch)) as batch_call, \
             mock.patch.object(wmanager.firecloud.api, "update_entity", side_effect=list(single)) as single_call, \
             mock.patch.object(wmanager.time, "sleep") as sleep, \
             mock.patch.object(wmanager.WorkspaceManager, "hound", new_callable=mock.PropertyMock,
                               return_value=mock.Mock(_enabled=False)), \
             contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                wm.update_entity_attributes("pair", self.ATTRS)
            except APIException as e:
                raised = e
        waits = [call.args[0] for call in sleep.call_args_list]
        return batch_call.call_count, single_call.call_count, waits, out.getvalue(), err.getvalue(), raised

    def test_an_update_that_is_accepted_is_sent_once(self):
        batch, single, waits, out, err, raised = self.run_update([response(204)])
        self.assertEqual((batch, single, waits, raised), (1, 0, [], None))
        self.assertIn("Successfully updated attributes", out)

    def test_a_refused_update_is_sent_again_until_it_is_accepted(self):
        """Tasks that finish together each write their own columns of one pair; all but one are refused."""
        batch, single, waits, out, err, raised = self.run_update([conflict(), conflict(), response(204)])
        self.assertEqual((batch, single, raised), (3, 0, None))
        self.assertEqual(len(waits), 2)
        self.assertIn("Successfully updated attributes", out)

    def test_a_refusal_is_not_reported_as_an_error(self):
        """It used to print a traceback and fall back to the per-entity endpoint, which could be refused too."""
        _, single, _, out, err, _ = self.run_update([conflict(), response(204)])
        self.assertEqual(single, 0)
        self.assertNotIn("Traceback", err)
        self.assertNotIn("slower fallback", out)
        self.assertIn("trying again", out)

    def test_the_waits_grow_are_random_and_have_a_ceiling(self):
        tries = wmanager.CONCURRENT_MODIFICATION_TRIES
        with mock.patch.object(wmanager.random, "uniform", side_effect=lambda low, high: high) as uniform:
            batch, _, waits, _, _, _ = self.run_update([conflict()] * (tries - 1) + [response(204)])
        self.assertEqual(batch, tries)
        self.assertEqual(waits, [min(wmanager.CONCURRENT_MODIFICATION_MAX_WAIT, 2 ** n) for n in range(1, tries)])
        self.assertTrue(all(call.args[0] > 0 for call in uniform.call_args_list), "never at once")

    def test_any_other_failure_of_the_batch_endpoint_still_falls_back_at_once(self):
        batch, single, waits, out, err, raised = self.run_update([response(404, "not found")], [response(200)])
        self.assertEqual((batch, single, waits, raised), (1, 1, [], None))
        self.assertIn("slower fallback", out)
        self.assertIn("Successfully updated p1", out)

    def test_the_fallback_is_sent_again_when_it_is_refused(self):
        batch, single, waits, out, err, raised = self.run_update([response(404, "not found")],
                                                                 [conflict(), response(200)])
        self.assertEqual((batch, single, raised), (1, 2, None))
        self.assertEqual(len(waits), 1)

    def test_an_update_refused_every_time_fails(self):
        tries = wmanager.CONCURRENT_MODIFICATION_TRIES
        batch, single, waits, out, err, raised = self.run_update([conflict()] * tries, [conflict()] * tries)
        self.assertEqual((batch, single), (tries, tries))
        self.assertIsInstance(raised, APIException)
        self.assertIn("concurrent modifications", str(raised))


class RecognizingTheRefusal(unittest.TestCase):
    def test_by_the_exception_rawls_names(self):
        self.assertTrue(wmanager._is_concurrent_modification(conflict()))

    def test_by_its_message_alone(self):
        self.assertTrue(wmanager._is_concurrent_modification(
            response(409, "Detected concurrent modifications to entity pair/p1.")))

    def test_another_server_error_is_not_one(self):
        self.assertFalse(wmanager._is_concurrent_modification(response(500, "Internal server error")))

    def test_an_accepted_update_is_not_one(self):
        self.assertFalse(wmanager._is_concurrent_modification(response(204)))
        self.assertFalse(wmanager._is_concurrent_modification(response(200, "concurrent modification")))


if __name__ == "__main__":
    unittest.main()
