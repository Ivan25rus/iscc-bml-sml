import unittest
from unittest.mock import patch
import test_mt5_bridge
from new_york_trade_limits import check_daily_budget

class Budget(unittest.TestCase):
    def test_expired_after_commit(self):
        f = test_mt5_bridge.BridgeTests()
        f.setUp()
        self.addCleanup(f.doCleanups)
        from mt5_bridge import new_york_deadline_fields
        due = int(f.order['expiresAt']//60000+1)*60000
        date, clock_text, _ = new_york_deadline_fields(due)
        now = due/1000 - 1
        f.order.update(expiresAt=due+2000, closeAtUtc=due, closeTimeZone='America/New_York',
                       closeLocalDate=date,closeLocalTime=clock_text,cancelPendingAtDeadline=True)
        def clock():
            return now + 2 if not f.bridge.db.in_transaction and f.bridge.db.execute(
                'SELECT count(*) FROM requests').fetchone()[0] else now
        with patch('time.time',side_effect=clock):
            result = f.bridge.place(f.order)['result']
        self.assertIn('expired before native send',result['reason'])
        self.assertFalse(f.mt5.sent)

    def test_bad_snapshot(self):
        for balance, pnl in ((0,0), (float('nan'),0), (100,float('inf')), (100,float('nan'))):
            with self.assertRaises(ValueError):
                check_daily_budget(balance,pnl,0,1)
