import asyncio
import unittest
from unittest.mock import Mock, call, patch

with patch("dotenv.load_dotenv"), patch("pymongo.MongoClient"):
    import main


def reply(status, body):
    response = Mock(status_code=status, text=str(body))
    response.json.return_value = body
    return response


class AnalyticsTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(main, "TWITTER_API_KEY", "fixture"))
        self.enterContext(patch.object(main, "KEYWORDS", ["one", "two", "three"]))
        self.db = self.enterContext(patch.object(main, "collection"))
        self.db.insert_one.return_value.inserted_id = 7
        self.get = self.enterContext(patch.object(main.requests, "get"))
        self.gone = reply(410, {"status": "error", "code": "service_discontinued"})

    def test_shutdown_after_empty_success_preserves_first_result_and_fails_job(self):
        self.get.side_effect = [reply(200, {"tweets": []}), self.gone]
        main.run_analytics_and_store()
        self.assertEqual(self.get.call_count, 2)
        saved, final = self.db.update_one.call_args_list
        first = saved.args[1]["$push"]["data"]
        self.assertEqual((first["keyword"], first["tweet_count"]), ("one", 0))
        self.assertEqual(final.args[0], {"_id": 7})
        self.assertEqual(final.args[1]["$set"]["status"], "failed")
        self.assertIn("service_discontinued", final.args[1]["$set"]["error"])

    def test_manual_results_distinguish_skipped_keywords_from_neutral_sentiment(self):
        self.get.return_value = self.gone
        rows = asyncio.run(main.get_analytics())
        self.assertEqual(self.get.call_count, 1)
        self.assertEqual([row["keyword"] for row in rows], main.KEYWORDS)
        for row in rows:
            self.assertIn("service_discontinued", row["error"])
            self.assertNotIn("average_sentiment", row)

    def test_other_failures_keep_processing_the_next_keyword(self):
        self.get.side_effect = [
            reply(410, {"code": "other"}),
            reply(429, {"code": "service_discontinued"}),
            reply(200, {"tweets": []}),
        ]
        main.run_analytics_and_store()
        self.assertEqual(self.get.call_count, 3)
        self.assertEqual(self.db.update_one.call_args,
                         call({"_id": 7}, {"$set": {"status": "completed"}}))
