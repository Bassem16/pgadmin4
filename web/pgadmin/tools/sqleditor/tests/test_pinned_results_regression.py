##########################################################################
#
# pgAdmin 4 - PostgreSQL Tools
#
# Copyright (C) 2013 - 2026, The pgAdmin Development Team
# This software is released under the PostgreSQL Licence
#
##########################################################################

"""Register the standalone store tests with pgAdmin's regression runner."""

import unittest

from pgadmin.utils.route import BaseTestGenerator
from pgadmin.tools.sqleditor.tests.test_pinned_results import (
    TestPinnedResults as StoreTestCase,
)


class TestPinnedResultsRegression(BaseTestGenerator):

    scenarios = [
        (name, {'test_name': name})
        for name in unittest.defaultTestLoader.getTestCaseNames(StoreTestCase)
    ]

    def setUp(self):
        """The isolated store requires no database connection."""

    def runTest(self):
        result = unittest.TestResult()
        StoreTestCase(self.test_name).run(result)
        self.assertTrue(result.wasSuccessful(),
                        result.failures + result.errors)
