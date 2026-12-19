import unittest

from removed_games import drop_removed, is_removed


class RemovedGamesTest(unittest.TestCase):
    def test_ponchatoula_broadmoor_removed_both_ways(self):
        self.assertTrue(is_removed("boys_soccer", "Ponchatoula", "Broadmoor", "11/16/2026"))
        self.assertTrue(is_removed("boys_soccer", "Broadmoor", "Ponchatoula", "11/16/2026"))

    def test_other_games_kept(self):
        self.assertFalse(is_removed("girls_soccer", "Ponchatoula", "Broadmoor", "11/16/2026"))
        self.assertFalse(is_removed("boys_soccer", "Ponchatoula", "Broadmoor", "1/16/2027"))
        games = [
            {"school": "Ponchatoula", "opponent": "Broadmoor", "game_date": "11/16/2026"},
            {"school": "Ponchatoula", "opponent": "Walker", "game_date": "11/16/2026"},
        ]
        self.assertEqual(len(drop_removed("boys_soccer", games)), 1)


if __name__ == "__main__":
    unittest.main()
