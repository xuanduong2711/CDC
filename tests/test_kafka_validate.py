import logging
import unittest

from src.kafka.kafka_validate import CDCMessageValidator

logging.getLogger("src.kafka.kafka_validate").disabled = True


def make_message(**overrides):
    message = {
        "op": "c",
        "source": {
            "version": "2.6.0",
            "connector": "mysql",
            "name": "dbserver1",
            "table": "customers",
            "ts_ms": 1710000000000,
        },
        "after": {"id": 1, "name": "Ada"},
        "before": None,
        "timestamp": 1710000000000,
    }
    message.update(overrides)
    return message


class CDCMessageValidatorTest(unittest.TestCase):
    def test_accepts_normalized_message_without_top_level_ts_ms(self):
        validator = CDCMessageValidator()

        is_valid, error = validator.validate_message_structure(make_message())

        self.assertTrue(is_valid)
        self.assertEqual(error, "")

    def test_duplicate_check_uses_normalized_timestamp(self):
        validator = CDCMessageValidator()
        first = make_message(timestamp=1710000000000)
        duplicate = make_message(timestamp=1710000000000)

        self.assertFalse(validator.check_duplicate(first))
        self.assertTrue(validator.check_duplicate(duplicate))
        self.assertEqual(validator.get_stats()["total_duplicates"], 1)

    def test_duplicate_check_falls_back_to_source_timestamp(self):
        validator = CDCMessageValidator()
        first = make_message(timestamp=None)
        duplicate = make_message(timestamp=None)

        self.assertFalse(validator.check_duplicate(first))
        self.assertTrue(validator.check_duplicate(duplicate))

    def test_invalid_operation_updates_validator_stats(self):
        validator = CDCMessageValidator()

        is_valid, error = validator.validate_operation("truncate")

        self.assertFalse(is_valid)
        self.assertEqual(error, "Invalid operation: truncate")
        self.assertEqual(validator.get_stats()["total_invalid_ops"], 1)


if __name__ == "__main__":
    unittest.main()
