import gzip
import http.client
import json
import threading
import unittest
from types import SimpleNamespace
from mt5_bridge import create_server


class CompactControlTest(unittest.TestCase):
    def test_keepalive_opt_in_preserves_receipt_and_resets_metrics(self):
        result = dict(status='ok', id='abc', accountResults={'900000004':dict(remainingVolume=0.1)}, details='a'*18000)
        calls = []
        def control(command):
            calls.append(command)
            return dict(result=result)
        bridge = SimpleNamespace(config=dict(account=900000004,server='test',token='fixture',symbols=['USTEC']),
            lock=threading.RLock(),chunk_entries=SimpleNamespace(close_position=control,protection=control,
                start=lambda:None, close=lambda:None, account_readiness=lambda: {}),envelope=lambda **kw:kw)
        server = create_server(bridge,('127.0.0.1',0))
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever,daemon=True).start()
        self.addCleanup(server.shutdown)
        conn=http.client.HTTPConnection(*server.server_address,timeout=3)
        self.addCleanup(conn.close)
        headers={'Authorization':'Bearer fixture','Accept-Encoding':'gzip'}
        for mode in [False,True,False]:
            conn.request('POST','/entry-plan-close','{}',dict(headers,**({'X-ISCC-Reply':'compact-v1'} if mode else {})))
            response=conn.getresponse()
            body=response.read()
            self.assertEqual(response.status,200,body[:100])
            if mode:
                metrics=json.loads(response.getheader('X-ISCC-Timing'))
                self.assertTrue(metrics['joined'])
                self.assertEqual(metrics['responseBytes'],len(body))
                self.assertEqual(response.getheader('Content-Encoding'),'gzip')
                body=gzip.decompress(body)
            else:
                self.assertIsNone(response.getheader('X-ISCC-Timing'))
                self.assertIsNone(response.getheader('Content-Encoding'))
            self.assertEqual(json.loads(body)['result'],result)
        conn.request('GET','/entry-readiness',headers={**headers,'X-ISCC-Timing':'1'})
        response=conn.getresponse()
        response.read()
        writes=json.loads(response.getheader('X-ISCC-Writes'))
        self.assertEqual(writes[0][0],metrics['trace'])
        self.assertGreaterEqual(writes[0][1],0)
        self.assertEqual(len(calls),3)
