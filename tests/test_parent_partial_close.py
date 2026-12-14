"""Whole-parent percentages: synthetic native execution and exact remainders."""
import copy
import itertools
import pathlib
import sys
import time
import unittest
from unittest.mock import patch

sys.path.insert(0,str(pathlib.Path(__file__).resolve().parent))
import test_account_controls as controls
from chunk_entry import IsolatedEntries
from parent_close_plan import partial_close_plan


class ParentPartialCloseTests(unittest.TestCase):
    def model(self):
        case=controls.AccountControlTests();self.addCleanup(case.doCleanups)
        return case.model()

    def command(self,f,identifier='parent-partial',percent=50):
        return dict(id=identifier,entryId=f.payload['id'],symbol=f.payload['symbol'],closePercent=percent,
            expiresAt=time.time()*1000+3000)

    def test_all_linked_accounts_close_percentage_of_current_whole_parent(self):
        f,root=self.model()
        before=[sum(row.volume for row in native.positions) for native in f.natives]
        levels=[{row.ticket:(row.sl,row.tp) for row in native.positions} for native in f.natives]
        command=self.command(f)
        response=f.engine.close_position(command)
        self.assertEqual(response['result']['status'],'ok',response)
        for index,(account,native) in enumerate(zip(('900000002','900000001'),f.natives)):
            result=response['result']['accountResults'][account]
            self.assertAlmostEqual(result['filledVolume'],before[index]/2)
            self.assertAlmostEqual(result['remainingVolume'],before[index]/2)
            self.assertAlmostEqual(sum(row.volume for row in native.positions),before[index]/2)
            self.assertTrue(all((row.sl,row.tp)==levels[index][row.ticket] for row in native.positions))
            local=f.engine.shards[account]._load(f.payload['id'])[2]
            self.assertTrue(local['entryReduced']);self.assertEqual(local['phase'],'stopped')
            self.assertTrue(local['accounts'][account]['userStopped'])
        counts=[len(native.sent) for native in f.natives]
        self.assertEqual(f.engine.close_position(command)['result'],response['result'])
        for _ in range(3):f.engine.tick()
        self.assertEqual([len(native.sent) for native in f.natives],counts)
        f.engine.close();f.engine=IsolatedEntries(root);root.chunk_entries=f.engine
        self.addCleanup(f.engine.close)
        self.assertEqual(f.engine.close_position(command)['result'],response['result'])
        self.assertEqual([len(native.sent) for native in f.natives],counts)

    def test_second_user_percentage_uses_remainder_and_full_close_still_works(self):
        f,root=self.model()
        self.assertEqual(f.engine.close_position(self.command(f))['result']['status'],'ok')
        second=f.engine.close_position(self.command(f,'next-partial',50))
        self.assertEqual(second['result']['status'],'ok',second)
        for result in second['result']['accountResults'].values():self.assertEqual(result['remainingVolume'],.25)
        command=self.command(f,'full-exit');command.pop('closePercent')
        self.assertEqual(f.engine.close_position(command)['result']['status'],'ok')
        self.assertTrue(all(not native.positions for native in f.natives))

    def test_unknown_account_never_replays_and_healthy_account_finishes(self):
        f,root=self.model();f.natives[1].close_unknown=True
        command=self.command(f)
        result=f.engine.close_position(command)['result']
        self.assertEqual(result['status'],'unknown',result)
        self.assertEqual(result['accountResults']['900000002']['status'],'ok')
        self.assertEqual(result['accountResults']['900000001']['status'],'unknown')
        counts=[len(native.sent) for native in f.natives]
        self.assertEqual(f.engine.close_position(command)['result'],result)
        self.assertEqual([len(native.sent) for native in f.natives],counts)

    def test_invalid_percentage_cannot_close_anything(self):
        f,root=self.model();counts=[len(native.sent) for native in f.natives]
        for value in [0,100,101,-1,float('nan'),True,'50']:
            with self.subTest(value=value),self.assertRaises(ValueError):
                f.engine.close_position(self.command(f,percent=value))
        self.assertEqual([len(native.sent) for native in f.natives],counts)

    def test_late_partial_recovery_requires_history_and_preserves_receipt(self):
        for percent in (25,50):
            with self.subTest(percent=percent):
                self.check_late_partial(percent)

    def check_late_partial(self,percent):
        from test_close_reconciliation import CloseReconciliationTests
        f,_=self.model()
        native=f.natives[1]
        CloseReconciliationTests.complete_opening_history(native)
        opened={p.identifier:copy.copy(p) for p in native.positions}
        account='900000001'
        shard=f.engine.shards[account]
        original=shard._owned_close_view
        before=[]
        def delayed(*args,**kwargs):
            if kwargs.get('preflight'):
                before.extend(original(*args,**kwargs))
            return before
        command=self.command(f,percent=percent)
        with patch.object(shard,'_owned_close_view',side_effect=delayed), \
                patch('chunk_entry.close_proof_checks',return_value=iter([])):
            reply=f.engine.close_position(command)
        self.assertEqual(reply['result']['accountResults'][account]['status'],'unknown')
        counts=[len(native.sent) for native in f.natives]
        load=lambda:shard._load(f.payload['id'])[2]
        pending=load()['closurePending']
        self.assertIn('pendingPartialProof',load())
        receipt=shard._closure_receipt(pending)
        if percent==50:
            self.assertFalse(shard.reconcile_closed_position(pending,f.payload['id']))
            for deal in native.history_deals:
                if deal.entry==1:
                    position=opened[deal.position_id]
                    deal.ticket,deal.order=position.ticket*100+2,position.ticket
                    deal.type,deal.price=1-position.type,position.sl
        call=shard._call
        def missing_history(account,method,*args):
            if method=='entry_position_remainder': raise ValueError('History unavailable')
            return call(account,method,*args)
        with patch.object(shard,'_call',side_effect=missing_history):
            self.assertFalse(shard.reconcile_closed_position(pending,f.payload['id']))
            self.assertEqual(load()['closurePending'],pending)
        self.assertTrue(shard.reconcile_closed_position(pending,f.payload['id']))
        state=load()
        self.assertNotIn('closurePending',state)
        self.assertNotIn('pendingPartialProof',state)
        self.assertEqual(state['positionLifecycle'],'open')
        self.assertTrue(state['accounts'][account]['userStopped'])
        self.assertEqual(shard._closure_receipt(pending),receipt)
        self.assertEqual(counts,[len(native.sent) for native in f.natives])
        self.assertEqual(f.engine.close_position(self.command(f,'next'))['result']['status'],'ok')

    def test_partial_visible_after_550ms_uses_only_one_send(self):
        f,_=self.model()
        shard=f.engine.shards['900000001']
        row=dict(ticket='123',status='open',volume=3.1)
        plan=dict(volume=.7,remaining=2.4,volumes={'123':.7})
        reply=dict(account='900000001',server=shard.bridge.config['server'],result=dict(
            status='ok',operation='close',retcode=10009,providerOrderId='456',
            ticket='123',filledVolume=.7,fillPrice=0))
        now=0.
        def sleep(delay):
            nonlocal now
            now+=delay
        with patch('async_parent_close.time') as clock, patch.object(shard,'_call',return_value=reply) as send, \
                patch.object(shard,'_owned_close_view',side_effect=lambda *args:[row if now<.55 else dict(row,volume=2.4)]):
            clock.monotonic.side_effect=lambda:now
            clock.sleep.side_effect=sleep
            result=shard._close_account_positions('partial',f.payload,{},'900000001',[row],plan,{})
            self.assertEqual(result['status'],'ok',result)
            self.assertAlmostEqual(now,.75)
            send.assert_called_once()

    def test_partial_done_before_snapshot_never_resends(self):
        f,_=self.model()
        shard=f.engine.shards['900000001']
        account='900000001'
        rows=[dict(ticket='123',status='open',volume=3.1)]
        plan=dict(volume=.7,remaining=2.4,volumes={'123':.7})
        reply=dict(account=account,server=shard.bridge.config['server'],result=dict(
            status='ok',operation='close',retcode=10009,providerOrderId='456',
            ticket='123',filledVolume=.7,fillPrice=0))
        for volumes,valid,expected,reads in [([3.1,2.4],True,'ok',2),([2.3],True,'unknown',1),
                ([3.1,3.1,3.1],True,'unknown',3),([3.1],False,'unknown',1)]:
            reply['result']['retcode']=10009 if valid else 10008
            snapshots=[[dict(rows[0],volume=v)] for v in volumes]
            with patch.object(shard,'_call',return_value=reply) as send, \
                    patch.object(shard,'_owned_close_view',side_effect=snapshots) as read, \
                    patch('chunk_entry.close_proof_checks',return_value=iter([None,None])):
                result=shard._close_account_positions('partial',f.payload,{},account,rows,plan,{})
                self.assertEqual(result['status'],expected,result)
                self.assertEqual(read.call_count,reads)
                send.assert_called_once()


class PartialPlanTests(unittest.TestCase):
    def rows(self,volumes):
        return [dict(ticket=str(i+1),status='open',volume=v) for i,v in enumerate(volumes)]

    def test_step_rounding_does_not_depend_on_ticket_partition(self):
        spec=dict(quantityStep=.1,minQty=.1,maxQty=100)
        for volumes in [[.5],[.3,.2],[.1,.1,.1,.1,.1]]:
            result=partial_close_plan(self.rows(volumes),spec,50)
            self.assertEqual(result['volume'],.2)
            self.assertEqual(result['remaining'],.3)
        self.assertEqual(partial_close_plan(self.rows([.3,.3,.2]),spec,50)['volume'],.4)

    def test_minimum_remainders_match_exhaustive_small_allocations(self):
        for minimum in [1,2,3]:
            spec=dict(quantityStep=1,minQty=minimum,maxQty=10)
            for sizes in itertools.product(range(minimum,6),repeat=3):
                choices=[[v for v in range(size+1) if v==0 or v>=minimum and (v==size or size-v>=minimum)] for size in sizes]
                possible={sum(parts) for parts in itertools.product(*choices)}
                for percent in [25,50,75]:
                    target=sum(sizes)*percent//100
                    if 0<target<sum(sizes) and target in possible:
                        plan=partial_close_plan(self.rows(sizes),spec,percent)
                        self.assertEqual(sum(plan['volumes'].values()),target)
                        for index,size in enumerate(sizes):self.assertIn(plan['volumes'][str(index+1)],choices[index])
                    else:
                        with self.assertRaises(ValueError):partial_close_plan(self.rows(sizes),spec,percent)

    def test_huge_units_do_not_require_volume_sized_memory(self):
        plan=partial_close_plan(self.rows([1_000_000.,1_000_000.]),dict(quantityStep=.00001,minQty=.00001,maxQty=1_000_000.),50)
        self.assertEqual(plan['volume'],1_000_000.)


if __name__=='__main__':unittest.main()
