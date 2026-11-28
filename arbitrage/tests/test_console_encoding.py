import io
import unittest
from unittest.mock import patch
from main import configure_console


class ConsoleEncodingTests(unittest.TestCase):
    def test_real_text_streams_are_configured(self):
        with io.TextIOWrapper(io.BytesIO(), encoding="ascii") as stdout, io.TextIOWrapper(io.BytesIO(), encoding="ascii") as stderr:
            with patch("main.sys.stdout", stdout), patch("main.sys.stderr", stderr):
                configure_console()
            self.assertEqual(stdout.encoding, "utf-8")
            self.assertEqual(stderr.encoding, "utf-8")
            self.assertEqual(stdout.errors, "replace")
            self.assertEqual(stderr.errors, "replace")

    def test_redirected_streams_without_reconfigure(self):
        stdout, stderr = io.StringIO(), io.StringIO()
        with patch("main.sys.stdout", stdout), patch("main.sys.stderr", stderr):
            configure_console()
        self.assertFalse(stdout.closed)
        self.assertFalse(stderr.closed)
