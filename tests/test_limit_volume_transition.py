"""Reproduce a filled return limit with a stale pending row in an isolated lane."""
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import test_isolated_entry_engines as isolated
from chunk_entry import LIMIT_VOLUME_MISMATCH, LimitSnapshotRace, LimitVolumeChanged


class LimitVolumeTransitionTests(unittest.TestCase):
    def pending(self):
        helpers = isolated.IsolatedEngineTests()
        self.addCleanup(helpers.doCleanups)
        fixture = helpers.make('sell')
        fixture.payload.update(mirrorAccounts=[], chunkVolume=1., chunkPercent=100.)
        native = fixture.natives[0]
        fixture.quote(native, 24993.)
        fixture.engine.arm(fixture.payload)
        helpers.until(fixture, lambda state: state['accounts']['900000002'].get('pendingVolume') == 1.)
        lane = fixture.engine.shards['900000002']
        pending = native.orders[0]
        return helpers, fixture, native, lane, pending

    @staticmethod
    def fill_limit(native, pending):
        native.orders.remove(pending)
        price = pending.price_open+.02
        volume = pending.volume_current
        native.positions.append(native.position_from(pending.ticket, dict(symbol=pending.symbol,
            type=native.ORDER_TYPE_SELL, volume=volume, price=price, sl=pending.sl, tp=pending.tp, comment=pending.comment)))
        native.history_orders.append(SimpleNamespace(ticket=pending.ticket, symbol=pending.symbol,
            position_id=pending.ticket, state=4, type=pending.type, volume_initial=volume,
            volume_current=0., sl=pending.sl, tp=pending.tp))
        incoming = SimpleNamespace(ticket=pending.ticket+1, order=pending.ticket,
            symbol=pending.symbol, position_id=pending.ticket, entry=0,
            type=native.ORDER_TYPE_SELL, volume=volume, price=price, reason=3)
        native.history_deals.append(incoming)
        return incoming

    def test_torn_terminal_read_pauses_then_recovers_fill_without_another_trade(self):
        helpers, fixture, native, lane, pending = self.pending()
        # The broker has filled the full order, but its orders view still
        # reports the old 100% remainder along with the new position.
        with patch.object(native, 'orders_get', return_value=(pending,)):
            self.fill_limit(native, pending)
            helpers.until(fixture, lambda _: (lane._load(fixture.payload['id'])[2]
                .get('reconciliation') or {}).get('limitSnapshotRace') is True)
            self.assertEqual(lane._load(fixture.payload['id'])[2]['phase'], 'paused')
            self.assertEqual(len(native.sent), 1)
            self.assertFalse(fixture.markets(native))
        final = helpers.until(fixture, lambda state: state['phase']=='completed')
        self.assertEqual(final['accounts']['900000002']['filledVolume'], 1.)
        self.assertTrue(self.management_row(fixture)['entryPlan']['protectionReady'])
        self.assertFalse(fixture.markets(native))
        self.assertFalse(fixture.closes(native))
        self.assertEqual(len([row for row in native.sent if row['action']==native.TRADE_ACTION_PENDING]), 1)

    def test_foreign_protection_and_true_overfill_remain_hard_failures(self):
        _, fixture, native, lane, pending = self.pending()
        self.fill_limit(native,pending)
        with patch.object(native, 'orders_get', return_value=(pending,)):
            _, payload, state = lane._load(fixture.payload['id'])
            child = state['children'][0]
            view = fixture.primary.entry_limit_state(str(pending.ticket),pending.symbol)
        with self.assertRaises(LimitSnapshotRace):
            lane._hybrid_apply_limit_view(payload,state,child,'900000002',str(pending.ticket),view,False)
        position = view['positions'][0]
        position['lots'] = 1.1
        with self.assertRaises(LimitVolumeChanged) as denied:
            lane._hybrid_apply_limit_view(payload,state,child,'900000002',str(pending.ticket),view,False)
        self.assertNotIsInstance(denied.exception,LimitSnapshotRace)
        position['lots'], position['sl'] = 1., position['sl']+.1
        with self.assertRaisesRegex(ValueError,'protection changed'):
            lane._hybrid_apply_limit_view(payload,state,child,'900000002',str(pending.ticket),view,False)
        self.assertEqual(len(native.sent),1)

    def test_full_close_resolves_preexisting_unknown_limit_after_broker_stop(self):
        _, fixture, native, lane, pending = self.pending()
        self.mark_unknown(fixture,lane)
        incoming = self.fill_limit(native,pending)
        native.positions.clear()
        native.history_deals.append(SimpleNamespace(ticket=incoming.ticket+1, order=pending.ticket+2,
            symbol=pending.symbol, position_id=pending.ticket, entry=1,
            type=native.ORDER_TYPE_BUY, volume=incoming.volume, price=pending.sl, reason=4))
        command = fixture.close_command()
        result = lane.close_position(command)['result']
        self.assertEqual(result['status'],'ok',result)
        self.assertEqual(result['accountResults']['900000002']['positions'],
                         [dict(ticket=str(pending.ticket),status='closed',alreadyClosed=True)])
        self.assertEqual(len(native.sent),1)
        self.assertEqual(lane.close_position(command)['result'],result)
        self.assertEqual(len(native.sent),1)

    def test_full_close_recovers_live_fill_and_ignores_an_unrelated_position(self):
        _, fixture, native, lane, pending = self.pending()
        self.mark_unknown(fixture,lane)
        self.fill_limit(native,pending)
        position = native.positions[0]
        foreign = native.position_from(pending.ticket+100,dict(symbol=pending.symbol,type=native.ORDER_TYPE_SELL,
            volume=.15,price=position.price_open,sl=position.sl,tp=position.tp,comment='manual'))
        native.positions.append(foreign)
        reply = lane.close_position(fixture.close_command())['result']
        self.assertEqual(reply['status'],'ok',reply)
        self.assertEqual([row['position'] for row in fixture.closes(native)],[pending.ticket])
        self.assertEqual(native.positions,[foreign])
        self.assertFalse(fixture.markets(native))

    def test_management_recovers_an_old_fill_and_enables_exact_stop_edit(self):
        _, fixture, native, lane, pending = self.pending()
        self.mark_unknown(fixture,lane)
        self.fill_limit(native,pending)
        row = self.management_row(fixture)
        self.assertTrue(row['entryPlan']['protectionReady'])
        self.assertEqual(native.protection_sends, 0)
        command = self.stop_change(fixture, row, pending.sl-.10)
        result = fixture.engine.protection(command)['result']
        self.assertEqual(result['status'], 'ok', result)
        self.assertAlmostEqual(native.positions[0].sl, command['sl'])
        self.assertEqual([item['position'] for item in native.sent if item['action'] == native.TRADE_ACTION_SLTP],
                         [pending.ticket])
        self.assertEqual(fixture.engine.protection(command)['result'], result)
        self.assertEqual(native.protection_sends, 1)

    def test_exact_stop_edit_can_recover_the_live_fill_before_management_refresh(self):
        _, fixture, native, lane, pending = self.pending()
        self.mark_unknown(fixture,lane)
        self.fill_limit(native,pending)
        row = next(item for item in fixture.primary.entry_management()['orders'] if item['__isPosition'])
        command = self.stop_change(fixture, row, pending.sl-.10)
        result = fixture.engine.protection(command)['result']
        self.assertEqual(result['status'], 'ok', result)
        self.assertAlmostEqual(native.positions[0].sl, command['sl'])
        self.assertEqual(native.protection_sends, 1)

    def test_exact_stop_edit_waits_if_opening_still_has_pending_volume(self):
        _, fixture, native, lane, pending = self.pending()
        self.mark_unknown(fixture,lane)
        self.fill_limit(native,pending)
        row = next(item for item in fixture.primary.entry_management()['orders'] if item['__isPosition'])
        with patch.object(native, 'orders_get', return_value=(pending,)):
            self.assertFalse(self.management_row(fixture)['entryPlan']['protectionReady'])
            result = fixture.engine.protection(self.stop_change(fixture, row, pending.sl-.10))['result']
        self.assertEqual(result['status'], 'rejected', result)
        self.assertIn('waiting for exact broker confirmation', result['accountResults']['900000002']['reason'])
        self.assertEqual(native.protection_sends, 0)
        self.assertEqual(len(native.sent), 1)

    @staticmethod
    def management_row(fixture):
        view = dict(fixture.primary.entry_management(), connected=True, evidenceReady=True)
        fixture.engine.decorate_management({'900000002': view})
        return next(row for row in view['orders'] if row['__isPosition'])

    @staticmethod
    def stop_change(fixture, row, sl):
        return fixture.command(sl=sl, capturedAccounts=['900000002'], capturedSide=row['type'],
            capturedTarget=dict(account='900000002', ticket=str(row['ticket']), volume=row['lots'],
                                fillPrice=row['open_price'], sl=row['sl'], tp=row['tp']))

    @staticmethod
    def mark_unknown(fixture,lane):
        lane._drain_lanes(fixture.payload['id'])
        with lane.lock:
            state = lane._load(fixture.payload['id'])[2]
            state.update(phase='unknown',reason=LIMIT_VOLUME_MISMATCH,lanePhases={'900000002':'unknown'})
            lane._save(state)
