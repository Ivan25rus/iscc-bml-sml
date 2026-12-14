import copy
import io
import http.client
import json
import pathlib
import sys
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import urlsplit

sys.path.insert(0,str(pathlib.Path(__file__).resolve().parents[1]/'payload/vps'))
from lt_level_sync import LevelSnapshotStore, LevelSyncEndpoint, SCHEMA, LEASE_MS, MAX_BYTES, validate_snapshot

SESSION='12345678-1234-1234-1234-123456789abc'
OTHER='22345678-1234-1234-1234-123456789abc'

def payload(sequence=1,sent=1000000,session=SESSION):
    return dict(schema=SCHEMA,sessionId=session,sequence=sequence,sentAt=sent,leaseMs=LEASE_MS,
        groups=[dict(key='tv-ustec',symbol='USTEC',source='tv-mt5-candles',enabled=True,maxOffset=10,levels=[29450.,29460.])])

class StoreTests(unittest.TestCase):
    def setUp(self):
        self.now,self.mono=1000000,100
        self.store=LevelSnapshotStore(clock=lambda:self.now,monotonic=lambda:self.mono)

    def test_gold_lt_is_published_with_its_own_offset(self):
        update=payload()
        update['groups'].append(dict(key='tv-gold',symbol='XAUUSD',source='tv-mt5-candles',enabled=True,maxOffset=3,levels=[3600.06]))
        self.store.accept(update)
        self.assertEqual(self.store.view()['groups'],update['groups'])

    def test_missing_fresh_expired_and_monotonic_clock(self):
        self.assertEqual(self.store.view()['sourceStatus'],'missing')
        self.store.accept(payload());self.assertTrue(self.store.view()['available'])
        self.now+=59000;self.mono+=60
        self.assertFalse(self.store.view()['available'])
        self.now=1000000;self.mono=100
        self.assertFalse(self.store.view()['available'],'clock rollback must never revive expired levels')

    def test_duplicate_does_not_extend_lease_and_conflict_or_older_cannot_replace(self):
        value=payload();receipt=self.store.accept(value)
        self.now+=5000;self.mono+=5
        self.assertEqual(self.store.accept(value),receipt);self.assertEqual(self.store.view()['expiresAt'],1060000)
        changed=copy.deepcopy(value);changed['groups'][0]['levels']=[1]
        with self.assertRaises(ValueError):self.store.accept(changed)
        self.store.accept(payload(2,self.now))
        with self.assertRaises(ValueError):self.store.accept(payload(1,self.now))
        with self.assertRaises(ValueError):self.store.accept(payload(3,self.now-1))

    def test_restart_retains_list_but_requires_new_publication(self):
        with tempfile.TemporaryDirectory() as directory:
            file=pathlib.Path(directory)/'lt-levels.json'
            original=LevelSnapshotStore(file,clock=lambda:self.now,monotonic=lambda:self.mono)
            original.accept(payload())
            restarted=LevelSnapshotStore(file,clock=lambda:self.now,monotonic=lambda:self.mono)
            self.assertEqual(restarted.view()['groups'],payload()['groups']);self.assertFalse(restarted.view()['available'])
            restarted.accept(payload());self.assertFalse(restarted.view()['available'])
            restarted.accept(payload(2));self.assertTrue(restarted.view()['available'])
            self.assertEqual(list(pathlib.Path(directory).glob('*.incoming')),[])

    def test_new_session_retires_previous_across_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            file=pathlib.Path(directory)/'lt-levels.json'
            store=LevelSnapshotStore(file,clock=lambda:self.now)
            store.accept(payload(99));store.accept(payload(1,session=OTHER))
            store=LevelSnapshotStore(file,clock=lambda:self.now)
            with self.assertRaisesRegex(ValueError,'Retired'):store.accept(payload(100))
            store.accept(payload(2,session=OTHER))

    def test_empty_publication_clears_old_list_and_view_is_defensive_copy(self):
        self.store.accept(payload());view=self.store.view();view['groups'][0]['levels'].clear()
        self.assertEqual(len(self.store.view()['groups'][0]['levels']),2)
        empty=payload(2);empty['groups']=[];self.store.accept(empty)
        self.assertEqual(self.store.view()['groups'],[])

    def test_disk_failure_cannot_publish_or_ack_new_state(self):
        self.store.accept(payload())
        with patch.object(self.store,'_save',side_effect=OSError('disk full')):
            with self.assertRaises(OSError):self.store.accept(payload(2))
        self.assertEqual(self.store.view()['sequence'],1)

    def test_malformed_and_stale_publications_rejected(self):
        variants=[]
        for key,value in [('sentAt',True),('sentAt',self.now-10001),('sentAt',self.now+1001),('sequence',True),('sequence',0),('leaseMs',99999),('sessionId','-'*36)]:
            item=payload();item[key]=value;variants.append(item)
        for key,value in [('enabled',1),('symbol','OTHER'),('maxOffset',-1),('levels',[1,1]),('levels',[float('nan')]),('levels',[True])]:
            item=payload();item['groups'][0][key]=value;variants.append(item)
        item=payload();item['credentials']='forbidden';variants.append(item)
        item=payload();item['groups']*=33;variants.append(item)
        for item in variants:
            with self.subTest(item=item),self.assertRaises(ValueError):validate_snapshot(item,self.now)
        self.assertEqual(self.store.view()['sourceStatus'],'missing')

    def test_corrupt_saved_metadata_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            file=pathlib.Path(directory)/'lt-levels.json'
            file.write_text(json.dumps(dict(snapshot=payload(),receivedAt='bad',retiredSessions=[])))
            self.assertEqual(LevelSnapshotStore(file).view()['sourceStatus'],'missing')

    def test_mobile_profile_survives_restart_and_rejected_updates_leave_levels_fresh(self):
        def validate(profile):
            if not isinstance(profile,dict) or 'profileId' not in profile:raise ValueError('Invalid profile')
        with tempfile.TemporaryDirectory() as directory:
            file=pathlib.Path(directory)/'lt-levels.json'
            store=LevelSnapshotStore(file,clock=lambda:self.now,validate_profile=validate)
            mobile={'profileId':'fixture-profile'}
            receipt=store.accept(dict(payload(),mobileProfile=mobile))
            self.assertEqual(receipt['mobileProfileId'],'fixture-profile')
            self.assertTrue(receipt['mobileProfileSync'])
            self.assertEqual(store.accept(payload(2))['mobileProfileId'],'fixture-profile')
            self.assertNotIn('mobileProfile',store.view())
            receipt=store.accept(dict(payload(3),mobileProfile={}))
            self.assertTrue(receipt['mobileProfileRejected'])
            self.assertIsNone(receipt['mobileProfileId'])
            self.assertEqual(store.view()['sequence'],3)
            restored=LevelSnapshotStore(file,clock=lambda:self.now,validate_profile=validate)
            self.assertEqual(restored.mobile_profile,mobile)
            self.assertTrue(restored.profile_rejected)
            self.assertFalse(restored.view()['available'])
            self.assertEqual(restored.accept(dict(payload(4),mobileProfile=mobile))['mobileProfileId'],'fixture-profile')
            self.assertFalse(restored.profile_rejected)

class EndpointTests(unittest.TestCase):
    def setUp(self):
        self.store=LevelSnapshotStore(clock=lambda:1000000)
        self.endpoint=LevelSyncEndpoint(dict(account=900000002,server='TEST'),self.store)
        self.replies=[]

    def handler(self,method='POST',value=None):
        body=json.dumps(payload() if value is None else value).encode()
        return SimpleNamespace(command=method,headers={'Content-Length':str(len(body))},rfile=io.BytesIO(body),reply=lambda *args:self.replies.append(args))

    def test_post_and_get_use_configuration_without_any_native_bridge(self):
        self.assertTrue(self.endpoint.handle(self.handler(),urlsplit('/lt-levels')))
        self.assertEqual(self.replies[-1][1]['ltReceipt']['sequence'],1)
        self.endpoint.handle(self.handler('GET'),urlsplit('/lt-levels'))
        self.assertEqual(self.replies[-1][1]['account'],900000002);self.assertTrue(self.replies[-1][1]['ltLevels']['available'])
        self.assertFalse(self.endpoint.handle(self.handler(),urlsplit('/quotes')))

    def test_body_bounds_encoding_and_query_reject_before_accept(self):
        for length in [0,MAX_BYTES+1]:
            handler=self.handler();handler.headers['Content-Length']=str(length)
            with self.assertRaises(ValueError):self.endpoint.handle(handler,urlsplit('/lt-levels'))
            self.assertEqual(handler.rfile.tell(),0)
        handler=self.handler();handler.headers['Transfer-Encoding']='chunked'
        with self.assertRaises(ValueError):self.endpoint.handle(handler,urlsplit('/lt-levels'))
        with self.assertRaises(ValueError):self.endpoint.handle(self.handler(),urlsplit('/lt-levels?account=other'))
        self.assertEqual(self.replies,[])

class ReceiverIntegrationTests(unittest.TestCase):
    def setUp(self):
        from test_mt5_bridge import Bridge, FakeMT5, create_server
        self.work=tempfile.TemporaryDirectory();self.addCleanup(self.work.cleanup)
        self.mt5=FakeMT5()
        config=dict(account=900000002,server='Example-MT5',symbols=['USTEC'],tradingEnabled=False,token='offline-fixture-token')
        self.bridge=Bridge(self.mt5,config,pathlib.Path(self.work.name)/'requests.db');self.addCleanup(self.bridge.db.close)
        self.server=create_server(self.bridge,('127.0.0.1',0))
        threading.Thread(target=self.server.serve_forever,kwargs={'poll_interval':.01},daemon=True).start()
        self.addCleanup(self.server.server_close);self.addCleanup(self.server.shutdown)

    def request(self,method,value=None,token='offline-fixture-token',path='/lt-levels'):
        connection=http.client.HTTPConnection(*self.server.server_address,timeout=2)
        try:
            connection.request(method,path,json.dumps(value) if value is not None else None,{'Authorization':'Bearer '+token})
            response=connection.getresponse();return response.status,json.loads(response.read())
        finally:connection.close()

    def test_authenticated_publication_and_read_never_use_native_envelope(self):
        self.bridge.envelope=lambda **_:self.fail('LT publication must not call native account identity')
        value=payload(sent=time.time()*1000)
        status,reply=self.request('POST',value)
        self.assertEqual(status,200);self.assertEqual(reply['ltReceipt']['sequence'],1)
        self.assertIn('lt-level-sync-v1',self.bridge._capabilities())
        status,reply=self.request('GET');self.assertTrue(reply['ltLevels']['available'])
        self.assertEqual(self.mt5.sent,[])
        self.assertEqual(self.bridge.db.execute('SELECT COUNT(*) FROM requests').fetchone()[0],0)

    def test_unauthorized_posts_cannot_change_mirror(self):
        status,_=self.request('POST',payload(sent=time.time()*1000),token='wrong')
        self.assertEqual(status,401);self.assertFalse(self.bridge.lt_level_sync.store.view()['available'])
        self.assertEqual(self.request('GET',token='wrong')[0],401)

    def test_authenticated_malformed_post_fails_without_trading(self):
        self.assertEqual(self.request('POST',{'schema':SCHEMA})[0],400)
        self.assertEqual(self.request('POST',payload(sent=time.time()*1000),path='/lt-levels?x=1')[0],400)
        self.assertEqual(self.mt5.sent,[]);self.assertEqual(self.bridge.lt_level_sync.store.view()['sourceStatus'],'missing')

if __name__=='__main__':unittest.main()
