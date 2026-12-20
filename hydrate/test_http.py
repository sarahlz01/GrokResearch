import os
import unittest
from unittest.mock import Mock, patch

import requests
from network import http


@patch.dict(os.environ, {"TWITTERIO_API_KEY": "original"}, clear=True)
class HydrationTests(unittest.TestCase):
    @patch.object(http.requests, "get")
    def test_stream_and_rehydration_calls(self, get):
        os.environ.update(HYDRATE_PROVIDER="blipbird", BLIPBIRD_API_KEY="selected")
        get.return_value = Mock(status_code=200)
        get.return_value.json.return_value = {"tweets": [], "next_cursor": ""}
        for path, query in [
            ("/twitter/tweet/advanced_search", {"query": "from:grok", "cursor": "p2"}),
            ("/twitter/tweet/thread_context", {"tweetId": "15"}),
            ("/twitter/tweets", {"tweet_ids": "15,16"}),
        ]:
            get.reset_mock()
            self.assertEqual(http.http_get(path, query)["tweets"], [])
            get.assert_called_once_with("https://api.blipbird.com" + path,
                                        headers={"X-API-Key": "selected"}, params=query,
                                        allow_redirects=False, timeout=30)

    @patch.object(http.requests, "get")
    def test_missing_selected_key(self, get):
        os.environ["HYDRATE_PROVIDER"] = "blipbird"
        with self.assertRaisesRegex(ValueError, "BLIPBIRD_API_KEY"):
            http.http_get("/twitter/tweets")
        get.assert_not_called()

    @patch.object(http.requests, "get")
    def test_gone_is_not_an_empty_search(self, get):
        get.return_value = Mock(status_code=410)
        with self.assertRaisesRegex(requests.HTTPError, "410"):
            http.http_get("/twitter/tweet/advanced_search")
        get.assert_called_once()
        self.assertEqual(get.call_args.kwargs["headers"]["X-API-Key"], "original")
        get.return_value.json.assert_not_called()
