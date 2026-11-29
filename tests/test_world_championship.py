import unittest
from season_standings import build_season_standings, world_championship_points


def podium(a, b, c):
    return dict(wc_p1=a, wc_p2=b, wc_p3=c)


class WorldChampionshipTests(unittest.TestCase):
    def test_scoring(self):
        actual = podium("A", "B", "C")
        for prediction, expected in [
            (podium("A","B","C"), 30),
            (podium("B","A","C"), 18),
            (podium("C","A","B"), 15),
            (podium("A","X","Y"), 6),
            (podium("B","X","Y"), 3),
            (podium("X","Y","Z"), 0),
            (podium("A","A","A"), 6),
        ]:
            self.assertEqual(world_championship_points(prediction, actual), expected)
        self.assertEqual(world_championship_points(actual, {}), 0)
        self.assertEqual(world_championship_points(actual, podium("A","A","C")), 0)

    def test_recalculation_and_gp_count(self):
        args = ([{"id":"gp"}], lambda w: {"gp":["A","B","C"]},
                lambda w: {"Alice": {}}, lambda w: {},
                lambda *a, **kw: {"qualif":{"total":2}, "sprint":{"total":3},
                                   "gp":{"total":4}, "bonus":{"total":1}, "total":10})
        rows, gps, rounds = build_season_standings(*args, championship_scores={"alice":30,"Bob":6})
        self.assertEqual(rows[0]["total"], 40)
        self.assertEqual(rows[0]["gps"], 1)
        self.assertEqual(rows[1]["gps"], 0)
        self.assertEqual(len(gps), 1)
        self.assertEqual(len(rounds), 1)
        corrected, _, _ = build_season_standings(*args, championship_scores={"alice":3})
        self.assertEqual(corrected[0]["total"], 13)
        original, _, _ = build_season_standings(*args)
        self.assertEqual(original[0]["total"], 10)
