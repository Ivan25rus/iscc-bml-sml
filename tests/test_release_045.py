import unittest
from types import SimpleNamespace
import test_mt5_bridge
from mt5_bridge import Bridge
from new_york_trade_limits import limits_policy, session_bounds
from datetime import datetime
from zoneinfo import ZoneInfo


class ReleaseTests(unittest.TestCase):
    def test_gold_capability_does_not_depend_on_a_specific_account(self):
        for login in (900000041, 900000042):
            owner = SimpleNamespace(config={'account':login,'symbols':['XAUUSD']},isolated_entries=True)
            self.assertIn('entry-gold-primary-single-order-v1', Bridge._capabilities(owner))
            owner.config['symbols']=['USTEC']
            self.assertNotIn('entry-gold-primary-single-order-v1', Bridge._capabilities(owner))

    def test_session_remains_unchanged(self):
        tz=ZoneInfo('America/New_York')
        self.assertIsNone(session_bounds(datetime(2026,12,14,8,30,tzinfo=tz).timestamp(),tz))
        self.assertEqual(limits_policy()['sessionStart'],'09:30')
        self.assertNotIn('sessionStartBySymbol',limits_policy())
        self.assertEqual(limits_policy()['dailyRiskPercentByAccount'],{})
