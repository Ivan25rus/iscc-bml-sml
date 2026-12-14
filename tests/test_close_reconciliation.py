"""Exact parent close recovery using temporary journals and fake MT5."""
import copy
import json
import os
import tempfile
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import test_entry_independence as independent
import test_hybrid_protection as legacy
from chunk_entry import CLOSE_PROOF_RECHECK_SECONDS, ChunkEntries, CloseHistoryPending, native_parent_close_id


class CloseReconciliationTests(unittest.TestCase):
    def proof_engine(self, read):
        engine = object.__new__(ChunkEntries)
        engine.bridge = SimpleNamespace(config={'server': 'fixture'})
        engine._owned_close_view = read
        return engine

    def test_early_exit_confirmation_slots(self):
        for ready, expected in ((.01,.025), (.07,.085), (.15,.16), (.22,.235)):
            now = 0.
            def sleep(delay):
                nonlocal now
                now += delay
            def read(*args, **kwargs):
                if now < ready:
                    raise CloseHistoryPending('Awaiting history')
                self.assertTrue(kwargs['exact_exit'])
                return [dict(ticket='12', status='closed')]
            with patch('async_parent_close.time', SimpleNamespace(monotonic=lambda:now, sleep=sleep)):
                self.proof_engine(read)._confirm_account_full_close('close-proof', {'symbol':'USTEC'},
                    {}, '900000004', {'12'}, {'98'}, None)
            self.assertAlmostEqual(now, expected)

    def test_full_exit_after_550ms_rechecks_only_the_owned_close(self):
        now = 0.
        def sleep(delay):
            nonlocal now
            now += delay
        def read(*args, **kwargs):
            if now:
                self.assertTrue(kwargs['exact_exit'])
                self.assertEqual(kwargs['close_control_id'], 'delayed-close')
            return [dict(ticket='12', status='open' if now < .55 else 'closed')]
        engine = self.proof_engine(read)
        with patch('async_parent_close.time', SimpleNamespace(monotonic=lambda:now, sleep=sleep)):
            result = ChunkEntries._confirm_account_full_close(engine, 'delayed-close', {'symbol':'SPX500'},
                {}, '900000001', {'12'}, {'98'}, None)
        self.assertEqual(result[0]['status'], 'closed')
        self.assertAlmostEqual(now, .75)

    def test_exact_exit_is_confirmed_between_previous_retry_slots(self):
        now = 0.

        def sleep(delay):
            nonlocal now
            now += delay

        def read(*args, **kwargs):
            if now < .18:
                raise CloseHistoryPending('Closing deal history has not arrived')
            self.assertTrue(kwargs['exact_exit'])
            self.assertEqual(kwargs['close_control_id'], 'close-proof')
            return [{'ticket': '12', 'status': 'closed'}]

        engine = self.proof_engine(read)
        clock = SimpleNamespace(monotonic=lambda: now, sleep=sleep)
        with patch('async_parent_close.time', clock):
            after = ChunkEntries._confirm_account_full_close(engine, 'close-proof', {'symbol': 'USTEC'}, {},
                                                              '900000002', {'12'}, {'98'}, None)
        self.assertEqual(after, [{'ticket': '12', 'status': 'closed'}])
        self.assertAlmostEqual(now, .20)

    def independent_parent(self):
        case = independent.EntryIndependenceTests()
        self.addCleanup(case.doCleanups)
        f, root = case.model()
        f.payload.update(chunkPercent=34, chunkVolume=.34)
        f.engine.arm(f.payload)
        independent.support.IsolatedEngineTests.until(self, f, lambda state: state['phase']=='completed')
        return f, root

    @staticmethod
    def complete_opening_history(native):
        for position in native.positions:
            order = next(row for row in native.history_orders if row.ticket==position.ticket)
            order.type = position.type
            order.volume_initial, order.sl, order.tp = position.volume, position.sl, position.tp
            deal = next(row for row in native.history_deals if row.position_id==position.identifier)
            deal.ticket, deal.order = position.ticket*100+1, order.ticket
            deal.type, deal.price = position.type, position.price_open

    @staticmethod
    def complete_exit_history(native, position, order):
        deal = native.history_deals[-1]
        deal.ticket, deal.order = position.ticket*100+2, order
        deal.type, deal.price = 1-position.type, position.sl

    def delay_close_history(self, native):
        self.complete_opening_history(native)
        send, history = native.order_send, native.history_deals_get
        ready = False

        def close_with_zero_reply_price(request):
            if request['action']!=native.TRADE_ACTION_DEAL or 'position' not in request:
                return send(request)
            position = next(row for row in native.positions if row.ticket==request['position'])
            reply = send(request)
            self.complete_exit_history(native, position, reply.order)
            reply.price = 0
            return reply

        def delayed_history(*args, ticket=None, **kwargs):
            rows = history(*args, **kwargs) if ticket is None else tuple(
                row for row in native.history_deals if getattr(row, 'order', None)==ticket)
            return tuple(row for row in rows if ready or row.entry==0)

        def release():
            nonlocal ready
            ready = True

        native.order_send, native.history_deals_get = close_with_zero_reply_price, delayed_history
        return release

    def stale_position_after_close(self, native, *, change_reply=None, hide_history=False, pending_ticket=None,
                                   stale_snapshots=1):
        release = self.delay_close_history(native)
        if not hide_history:
            release()
        previous = copy.deepcopy(native.positions if hide_history else native.positions[-1:])
        send, positions = native.order_send, native.positions_get
        closes, stale_reads = [], []

        def close_with_stale_snapshot(request):
            reply = send(request)
            if request['action'] == native.TRADE_ACTION_DEAL and 'position' in request:
                reply.order = 90000+len(closes)
                native.history_deals[-1].order = reply.order
                closes.append(request['position'])
                if change_reply is not None:
                    change_reply(reply)
                if pending_ticket is not None and len(closes)==3:
                    position = previous[-1]
                    native.orders.append(SimpleNamespace(ticket=pending_ticket,identifier=pending_ticket,
                        symbol=position.symbol,type=native.ORDER_TYPE_BUY_LIMIT,volume_current=.1,
                        price_open=position.price_open,sl=position.sl,tp=position.tp,position_id=0,comment=position.comment))
            return reply

        def positions_get(*args, **kwargs):
            if not args and not kwargs and len(closes)==3 and len(stale_reads)<stale_snapshots*len(previous):
                stale_reads.extend(row.ticket for row in previous)
                return tuple(previous)
            return positions(*args, **kwargs)

        native.order_send, native.positions_get = close_with_stale_snapshot, positions_get
        return closes, stale_reads

    def async_terminal_fixture(self, f, root):
        from async_parent_close import terminal_folder

        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        directory = temp.name
        root.config['entryAsyncClose'] = True
        workers = {}
        for native, bridge in zip(f.natives, f.bridges):
            bridge.config['entryAsyncClose'] = True
            shard = root.chunk_entries.shards[str(native.account.login)]
            shard.bridge.config['entryAsyncClose'] = True
            native.terminal_info = lambda: SimpleNamespace(data_path=directory, connected=True)
            folder = terminal_folder(directory, native.account.login)
            folder.mkdir(parents=True)
            (folder / 'ready').write_text(f'1\t{native.account.login}\t{native.account.server}\n')
            os.utime(folder / 'ready', (f.now, f.now))
            workers[native.account.login] = (native, bridge)
        return workers

    def test_durable_async_batches_dispatch_each_account_before_any_ticket_result(self):
        from async_parent_close import publish

        f, root = self.independent_parent()
        workers = self.async_terminal_fixture(f, root)
        self.delay_close_history(f.natives[1])()
        command = f.close_command(id='async-parent-close')
        submissions = {}

        def terminal(folder, batch, account, server, expires, requests):
            native, bridge = workers[account]
            queued = [(req['position'], req['symbol'], req['volume']) for req in requests]
            submissions[account] = queued
            for ticket, _, volume in queued:
                receipt = native_parent_close_id(root.chunk_entries._account_control_id(command['id'], str(account), 'close'),
                                                 str(account), str(ticket))
                saved = bridge._request_receipt(receipt)
                self.assertEqual((saved['status'], saved['asyncBatch'], saved['requestedVolume']), ('unknown', batch, volume))
            publish(folder,batch,account,server,expires,requests)
            self.assertEqual(len((folder / (batch + '.send')).read_text().splitlines()), len(queued) + 1)
            (folder / (batch + '.send')).unlink()
            rows = ['1\t' + batch]
            # Deliver results in reverse order. Every exact position must still
            # match its own durable command and independent broker proof.
            for index in reversed(range(len(requests))):
                req = requests[index]
                reply = native.order_send(req)
                if account == 900000001:
                    reply.order = 90000 + index
                    native.history_deals[-1].order = reply.order
                rows.append(f"{req['position']}\t1\t10009\t{reply.order}\t{reply.volume}\t{reply.price}\t{index * .4}")
            (folder / (batch + '.reply')).write_text('\n'.join(rows) + '\n')

        with patch('async_parent_close.publish', side_effect=terminal) as dispatched:
            result = f.engine.close_position(command)['result']
            self.assertEqual(result['status'], 'ok', result)
            self.assertEqual(dispatched.call_count, 2)
            for account, response in result['accountResults'].items():
                self.assertEqual(len(response['positions']), len(submissions[int(account)]))
                self.assertEqual(response['closeTiming']['batchDispatchSpreadMs'], .8)
                self.assertNotIn('orderCommandMs', response['closeTiming'])
            self.assertTrue(all(row.get('fillPriceSource') == 'broker-deal-history' and row['fillPrice'] > 0
                                for row in result['accountResults']['900000001']['positions']))
            self.assertEqual(f.engine.close_position(command)['result'], result)
            self.assertEqual(dispatched.call_count, 2)

    def test_missing_async_batch_reply_is_never_resent_or_fallen_back_to_execute(self):
        f, root = self.independent_parent()
        self.async_terminal_fixture(f, root)
        volumes = [len(native.positions) for native in f.natives]
        command = f.close_command(id='lost-async-close-reply')
        with patch('async_parent_close.wait_for_reply'), patch('async_parent_close.publish') as dispatched:
            first = f.engine.close_position(command)['result']
            replayed = f.engine.close_position(command)['result']
        self.assertEqual(dispatched.call_count, 2)
        self.assertEqual(first['status'], 'unknown')
        self.assertEqual(replayed['status'], 'unknown')
        self.assertEqual([len(native.positions) for native in f.natives], volumes)
        self.assertTrue(all(len(row['positions']) == 3 for row in first['accountResults'].values()))

    def test_two_symbols_can_publish_to_one_terminal_while_first_reply_is_pending(self):
        from async_parent_close import terminal_folder
        f, root = self.independent_parent()
        self.async_terminal_fixture(f, root)
        native, bridge = f.natives[0], f.bridges[0]
        bridge.config['symbols'] = ['USTEC', 'SPX500']
        captured = list(native.positions)[:2]
        native.positions.extend(SimpleNamespace(**{**vars(row), 'ticket': row.ticket+500,
                                                   'identifier': row.identifier+500, 'symbol': 'SPX500'})
                                for row in captured)
        account = str(native.account.login)
        batches = []
        for symbol in bridge.config['symbols']:
            identifier = 'batch-'+symbol
            requests = [dict(id=native_parent_close_id(identifier,account,str(row.ticket)),ticket=str(row.ticket),
                             symbol=symbol,volume=row.volume,expectedVolume=row.volume,expiresAt=f.now*1000+2000)
                        for row in native.positions if row.symbol==symbol][:2]
            batches.append(bridge.entry_close_batch(identifier,requests))
        folder = terminal_folder(native.terminal_info().data_path,account)
        self.assertTrue(all(row['available'] for row in batches))
        self.assertEqual(len(list(folder.glob('*.send'))),2)
        self.assertTrue((folder/'wake').exists())
        self.assertFalse(list(folder.glob('*.reply')))

    def test_three_done_closes_survive_multiple_stale_native_position_snapshots_without_resending(self):
        f, root = self.independent_parent()
        account = '900000001'
        closes, stale_reads = self.stale_position_after_close(f.natives[1],stale_snapshots=2)
        command = f.close_command(id='stale-open-close')
        shard = f.engine.shards[account]
        with patch.object(shard,'_owned_close_view',wraps=shard._owned_close_view) as view:
            response = f.engine.close_position(command)
        result, entry = response['result'], response['entry']
        self.assertEqual(result['status'], 'ok', result)
        recovered = result['accountResults'][account]['positions']
        self.assertEqual([(row['status'],row['retcode'],row['fillPriceSource']) for row in recovered],
                         [('ok',10009,'broker-deal-history')]*3)
        self.assertEqual([row['fillPrice'] for row in recovered], [next(
            deal.price for deal in f.natives[1].history_deals if str(deal.order)==row['providerOrderId']) for row in recovered])
        self.assertEqual(stale_reads, [closes[-1]]*2)
        self.assertEqual(len(set(closes)), 3)
        self.assertEqual([call.kwargs.get('exact_exit',False) for call in view.call_args_list], [False,False,True,True])
        self.assertTrue(entry['positionsClosed'])
        self.assertNotIn('closurePending', entry['accounts'][account])
        for outcome in result['accountResults'].values():
            for stage in ('queueMs', 'accountMs'):
                self.assertGreaterEqual(outcome['coordinatorTiming'][stage], 0)
            for stage in ('orderCommandMs', 'mt5Ms', 'proofMs', 'proofReadMs', 'proofWaitMs', 'priceRecoveryMs'):
                self.assertGreaterEqual(outcome['closeTiming'][stage], 0)
        self.assertEqual(result['accountResults'][account]['closeTiming']['proofReads'], 3)
        counts = [len(native.sent) for native in f.natives]
        self.assertEqual(root.receipt(command['id'])['result'], result)
        self.assertEqual(f.engine.close_position(command)['result'], result)
        self.assertEqual([len(native.sent) for native in f.natives], counts)

    def test_stale_open_snapshot_cannot_be_rechecked_after_inexact_native_close_results(self):
        for changed in (dict(retcode=10025),dict(order=0),dict(order=90000),dict(volume=0.01)):
            with self.subTest(changed=changed):
                f, _ = self.independent_parent()
                account = '900000001'
                closes, stale_reads = self.stale_position_after_close(f.natives[1],
                    change_reply=lambda reply: vars(reply).update(changed))
                shard = f.engine.shards[account]
                with patch.object(shard,'_owned_close_view',wraps=shard._owned_close_view) as view:
                    result = f.engine.close_position(f.close_command(id='inexact-native-close'))['result']
                self.assertEqual(result['accountResults'][account]['status'], 'unknown', result)
                self.assertEqual(stale_reads, [closes[-1]])
                self.assertEqual(len(set(closes)), 3)
                self.assertEqual([call.kwargs.get('exact_exit',False) for call in view.call_args_list], [False,False])

    def test_stale_open_handoff_requires_exact_history_and_no_owned_pending(self):
        for scenario,reason in (('history','no definite broker full-exit proof'),('pending','Owned pending orders are not settled')):
            with self.subTest(scenario=scenario):
                f, _ = self.independent_parent()
                account = '900000001'
                shard = f.engine.shards[account]
                cancelled = next(child for child in shard._load(f.payload['id'])[2]['children'] if child['state']=='cancelled')
                closes, stale_reads = self.stale_position_after_close(f.natives[1],
                    hide_history=scenario=='history',pending_ticket=int(cancelled['result']['providerOrderId']) if scenario=='pending' else None)
                with patch.object(shard,'_owned_close_view',wraps=shard._owned_close_view) as view:
                    response = f.engine.close_position(f.close_command(id='stale-open-unproven-exit'))
                result, entry = response['result'], response['entry']
                self.assertEqual(result['accountResults'][account]['status'], 'unknown', result)
                self.assertIn(reason, result['accountResults'][account]['reason'])
                self.assertIn('closurePending', entry['accounts'][account])
                self.assertTrue(stale_reads)
                self.assertEqual(len(set(closes)), 3)
                rechecks = len(CLOSE_PROOF_RECHECK_SECONDS) if scenario=='history' else 1
                self.assertEqual([call.kwargs.get('exact_exit',False) for call in view.call_args_list], [False,False]+[True]*rechecks)

    def test_absent_position_can_gain_exact_exit_history_during_bounded_recheck(self):
        f, _ = self.independent_parent()
        native, account = f.natives[1], '900000001'
        release = self.delay_close_history(native)
        native_send = native.order_send
        closes = []

        def send_with_distinct_close_orders(request):
            reply = native_send(request)
            if request['action']==native.TRADE_ACTION_DEAL and 'position' in request:
                closes.append(request['position'])
                reply.order = 90000+len(closes)
                native.history_deals[-1].order = reply.order
            return reply

        native.order_send = send_with_distinct_close_orders
        shard = f.engine.shards[account]
        original = shard._call
        watches = []

        def read_after_close(account, method, *args):
            if method=='entry_close_reconciliation':
                watches.append(args[1])
                if len(watches)==2:
                    release()
            return original(account,method,*args)

        with patch.object(shard,'_call',side_effect=read_after_close):
            result = f.engine.close_position(f.close_command(id='history-arrives-during-close'))
        self.assertEqual(result['result']['status'],'ok',result)
        self.assertTrue(result['entry']['positionsClosed'])
        self.assertEqual(len(watches),2)
        self.assertEqual(len(set(closes)),3)
        for watch in watches:
            self.assertEqual({(row['account'],row['positionTicket']) for row in watch},
                             {(account,str(ticket)) for ticket in closes})

    def test_matching_transaction_hint_triggers_proof_and_recovers_zero_prices(self):
        from async_parent_close import FILL_HINT_SLOTS, pending_fill_hints, terminal_folder

        f, _ = self.independent_parent()
        native, account = f.natives[1], '900000001'
        release = self.delay_close_history(native)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        native.terminal_info = lambda: SimpleNamespace(data_path=directory.name, connected=True)
        server = native.account.server
        folder = terminal_folder(directory.name, account)
        folder.mkdir(parents=True)
        marker = folder/'ready'
        marker.write_text(f'2\t{account}\t{server}\n')
        os.utime(marker, (f.now, f.now))
        send, closes = native.order_send, []

        def close_and_publish(request):
            reply = send(request)
            if request['action']==native.TRADE_ACTION_DEAL and 'position' in request:
                closes.append(request['position'])
                reply.order = 90000+len(closes)
                deal = native.history_deals[-1]
                deal.order, deal.price = reply.order, 25012.75
                hint = folder/f'fill-{reply.order % FILL_HINT_SLOTS}.hint'
                hint.write_text(f'1\t{account}\t{server}\t{request["symbol"]}\t{reply.order}\t{deal.ticket}\n')
                os.utime(hint, (f.now, f.now))
            return reply

        def expose_deals_on_hint(*args):
            hints = pending_fill_hints(*args)
            if hints:
                release()
            return hints

        native.order_send = close_and_publish
        shard = f.engine.shards[account]
        shard.bridge.config['entryAsyncClose'] = False
        with patch('async_parent_close.pending_fill_hints',side_effect=expose_deals_on_hint) as read_hints, \
                patch('chunk_entry.CLOSE_PROOF_RECHECK_SECONDS',(.2,.3,.4)), \
                patch.object(shard,'_owned_close_view',wraps=shard._owned_close_view) as view:
            result = f.engine.close_position(f.close_command(id='transaction-close'))['result']
        self.assertEqual(result['status'],'ok',result)
        self.assertEqual(read_hints.call_count,1)
        self.assertEqual([call.kwargs.get('exact_exit',False) for call in view.call_args_list], [False,False,True])
        self.assertEqual(len(set(closes)),3)
        self.assertEqual([row['fillPrice'] for row in result['accountResults'][account]['positions']], [25012.75]*3)

    def test_exit_price_requires_exact_order_position_and_volume(self):
        f, _ = self.independent_parent()
        native, bridge = f.natives[1], f.bridges[1]
        position = native.positions[0]
        rows = [SimpleNamespace(ticket=41,order=90001,position_id=position.ticket,symbol=position.symbol,
                                entry=1,type=1-position.type,volume=.2,price=25010.),
                SimpleNamespace(ticket=42,order=90001,position_id=position.ticket,symbol=position.symbol,
                                entry=1,type=1-position.type,volume=.1,price=25013.)]
        native.history_deals_get = lambda **_: tuple(rows)
        target = ('90001',str(position.ticket),.3)
        self.assertAlmostEqual(bridge.entry_close_prices(position.symbol,'buy',[target])['prices']['90001'],25011.)
        for field,value in (('order',90002),('position_id',999),('volume',.05),('ticket',rows[0].ticket),('entry',0)):
            with self.subTest(field=field):
                previous = getattr(rows[1],field)
                setattr(rows[1],field,value)
                self.assertEqual(bridge.entry_close_prices(position.symbol,'buy',[target])['prices'],{})
                setattr(rows[1],field,previous)

    def test_three_native_successes_with_zero_price_wait_for_exact_delayed_exit_history(self):
        f, root = self.independent_parent()
        native, account = f.natives[1], '900000001'
        release = self.delay_close_history(native)
        command = f.close_command(id='delayed-close')
        response = f.engine.close_position(command)
        receipt, state = response['result'], response['entry']
        affected = receipt['accountResults'][account]
        self.assertEqual(receipt['accountResults']['900000002']['status'], 'ok')
        self.assertEqual(affected['status'], 'unknown')
        self.assertIn('no definite broker full-exit proof', affected['reason'])
        self.assertEqual([(row['status'],row['retcode'],row['fillPrice']) for row in affected['positions']],
                         [('ok',10009,0)]*3)
        self.assertEqual(state['accounts'][account]['closurePending'], affected['controlId'])
        self.assertFalse(native.positions or native.orders)
        counts = [len(terminal.sent) for terminal in f.natives]

        release()
        closed = f.engine.get(command['entryId'])
        self.assertEqual(closed['positionLifecycle'], 'closed')
        self.assertFalse(closed['hasOpenPositions'])
        self.assertNotIn('closurePending', closed['accounts'][account])
        self.assertEqual(root.receipt(command['id'])['result'], receipt)
        self.assertEqual(f.engine.close_position(command)['result'], receipt)
        self.assertEqual([len(terminal.sent) for terminal in f.natives], counts)

    def test_own_native_unknown_can_prove_full_exits_without_weakening_other_guards(self):
        f, root = self.independent_parent()
        native, bridge, account = f.natives[1], f.bridges[1], '900000001'
        self.complete_opening_history(native)
        captures = {str(row.ticket):row for row in native.positions}
        native.close_unknown = native.close_apply_then_unknown = True
        command = f.close_command(id='native-unknown-close')
        result = f.engine.close_position(command)['result']
        lane = result['accountResults'][account]
        self.assertEqual(lane['status'], 'unknown')
        self.assertEqual(len(lane['positions']), 1)
        ticket = lane['positions'][0]['ticket']
        self.assertEqual(lane['positions'][0]['status'], 'unknown')
        close_id = native_parent_close_id(lane['controlId'], account, ticket)
        native_receipt = bridge._request_receipt(close_id)
        self.assertEqual(native_receipt['status'], 'unknown')
        self.complete_exit_history(native, captures[ticket], 91001)
        self.assertIn('closurePending', f.engine.get(command['entryId'])['accounts'][account])
        for index, position in enumerate(list(native.positions), 2):
            f.native_exit(native, position, position.volume)
            self.complete_exit_history(native, position, 91000+index)
        counts = [len(terminal.sent) for terminal in f.natives]
        watch = [dict(account=account,ticket=ticket,symbol=command['symbol'])]
        self.assertEqual(bridge.entry_management(watch)['openingStates'][ticket]['phase'], 'unknown')
        with self.assertRaisesRegex(ValueError, 'Unconfirmed management command'):
            bridge.check_rule_unknown(dict(id='new-close',ticket=ticket,symbol=command['symbol']))

        shard = f.engine.shards[account]
        original_call = shard._call

        def mismatched_view(field, value):
            def call(account, method, *args):
                view = original_call(account, method, *args)
                if method == 'entry_close_reconciliation':
                    view = copy.deepcopy(view)
                    if field=='account':
                        view['account'] = value
                    else:
                        view['openingStates'][ticket]['openingProof'][field] = value
                return view
            return call

        for field,value in [('account','900000004'),('openingTicket','999'),('positionId','999'),
                            ('symbol','SPX500'),('side','sell'),('volume',.01),('fillPrice',1.)]:
            with self.subTest(field=field), patch.object(shard,'_call',side_effect=mismatched_view(field,value)):
                self.assertIn('closurePending', f.engine.get(command['entryId'])['accounts'][account])

        pending = SimpleNamespace(ticket=91919,identifier=91919,symbol=command['symbol'],type=native.ORDER_TYPE_BUY_LIMIT,
            volume_current=.1,price_open=25000.,sl=24984.,tp=0.,position_id=0,comment='unsettled')
        native.orders.append(pending)
        self.assertIn('closurePending', f.engine.get(command['entryId'])['accounts'][account])
        native.orders.clear()

        with bridge.lock:
            bridge.db.execute('INSERT INTO requests VALUES (?,?,?)',('foreign','digest',json.dumps(dict(status='unknown',operation='modify',ticket='999'))))
            bridge.db.execute('INSERT INTO request_targets VALUES (?,?,?)',('foreign','999',command['symbol']))
            bridge.db.commit()
        self.assertIn('closurePending', f.engine.get(command['entryId'])['accounts'][account])
        with bridge.lock:
            bridge.db.execute('DELETE FROM requests WHERE id=?',('foreign',))
            bridge.db.execute('DELETE FROM request_targets WHERE id=?',('foreign',))
            bridge.db.execute('UPDATE request_targets SET ticket=? WHERE id=?',('999',close_id))
            bridge.db.commit()
        self.assertIn('closurePending', f.engine.get(command['entryId'])['accounts'][account])
        with bridge.lock:
            bridge.db.execute('UPDATE request_targets SET ticket=?,symbol=? WHERE id=?',(ticket,'SPX500',close_id))
            bridge.db.commit()
        self.assertIn('closurePending', f.engine.get(command['entryId'])['accounts'][account])
        with bridge.lock:
            bridge.db.execute('UPDATE request_targets SET symbol=? WHERE id=?',(command['symbol'],close_id))
            bridge.db.commit()

        self.assertEqual(f.engine.get(command['entryId'])['positionLifecycle'], 'closed')
        self.assertEqual(root.receipt(command['id'])['result'], result)
        self.assertEqual(bridge._request_receipt(close_id), native_receipt)
        self.assertEqual(bridge.entry_management(watch)['openingStates'][ticket]['phase'], 'unknown')
        self.assertEqual([len(terminal.sent) for terminal in f.natives], counts)

    def test_legacy_get_confirms_full_exit_of_an_underfilled_parent(self):
        f = legacy.HybridProtectionTests()
        f.setUp()
        self.addCleanup(f.doCleanups)
        f.make()
        state = f.entry(active=True)
        account = '900000002'
        self.assertLess(state['accounts'][account]['filledVolume'], state['accounts'][account]['targetVolume'])
        native = f.natives[0]
        release = self.delay_close_history(native)
        command = f.close_command(id='legacy-underfilled-close')
        response = f.engine.close_position(command)
        self.assertEqual(response['result']['status'], 'unknown')
        self.assertFalse(native.positions or native.orders)
        count = len(native.sent)

        release()
        closed = f.engine.get(command['entryId'])
        self.assertEqual(closed['positionLifecycle'], 'closed')
        self.assertNotIn('closurePending', closed)
        self.assertEqual(f.engine._closure_receipt(command['id'])[1], response['result'])
        self.assertEqual(len(native.sent), count)


if __name__=='__main__':
    unittest.main()
