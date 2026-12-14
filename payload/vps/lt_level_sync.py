"""Durable, authenticated LT configuration mirror. Never imports or calls MT5.

Only the existing desktop mTLS/Bearer endpoint may publish configuration.
After its heartbeat stops, managed candle groups can use fresh, acknowledged
VPS candle records. A cached desktop list alone never renews its own lease.
"""
import copy
import hashlib
import json
import math
import os
import pathlib
import re
import threading
import time
import uuid

CAPABILITY = 'lt-level-sync-v1'
SCHEMA = 'iscc-lt-snapshot-v1'
LEASE_MS = 60000
MAX_BYTES = 65536
VPS_REFRESH_SECONDS = 5
VPS_LEASE_MS = 15000
TRADING_SYMBOLS = ('USTEC', 'SPX500', 'XAUUSD')


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def validate_snapshot(value, now):
    required = {'schema', 'sessionId', 'sequence', 'sentAt', 'leaseMs', 'groups'}
    if not isinstance(value, dict) or not required <= set(value) <= required | {'mobileProfile'}:
        raise ValueError('Invalid LT snapshot fields')
    if value['schema'] != SCHEMA or not isinstance(value['sessionId'], str) or not re.fullmatch(r'[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}', value['sessionId']):
        raise ValueError('Invalid LT publisher session')
    if type(value['sequence']) is not int or not 1 <= value['sequence'] <= 2**53-1:
        raise ValueError('Invalid LT sequence')
    sent = value['sentAt']
    if type(sent) not in (int, float) or not math.isfinite(sent) or sent > now+1000 or now-sent > 10000:
        raise ValueError('LT publication expired or publisher clock is incorrect')
    if type(value['leaseMs']) is not int or value['leaseMs'] != LEASE_MS:
        raise ValueError('Invalid LT source lease')
    groups = value['groups']
    if not isinstance(groups, list) or len(groups) > 32:
        raise ValueError('Invalid LT groups')
    keys = set();count = 0
    for group in groups:
        if not isinstance(group, dict) or set(group) != {'key', 'symbol', 'source', 'enabled', 'maxOffset', 'levels'}:
            raise ValueError('Invalid LT group fields')
        key = group['key']
        if not isinstance(key, str) or not 1 <= len(key) <= 128 or key in keys:
            raise ValueError('Invalid or repeated LT group key')
        keys.add(key)
        if group['symbol'] not in TRADING_SYMBOLS or group['source'] not in ('manual', 'tv-mt5-candles') or type(group['enabled']) is not bool:
            raise ValueError('Invalid LT symbol or source')
        offset = group['maxOffset']
        if type(offset) not in (int, float) or not math.isfinite(offset) or offset < 0:
            raise ValueError('Invalid LT distance')
        levels = group['levels']
        if not isinstance(levels, list) or any(type(n) not in (int, float) or not math.isfinite(n) or n <= 0 for n in levels):
            raise ValueError('Invalid LT price')
        if len(levels) != len(set(levels)):
            raise ValueError('Repeated LT price')
        count += len(levels)
    if count > 2048 or len(canonical(value).encode()) > MAX_BYTES:
        raise ValueError('LT snapshot exceeds limits')
    return copy.deepcopy(value)


class VPSCandleSource:
    """Shared demand-driven display cache; admission always reads current proof.

    The provider is the receiver's existing separate read-only candle worker.
    No quote subscription, trading worker, order API or extra MT5 login is owned
    here. Only the worker's acknowledged current generation can supply prices.
    """
    def __init__(self, read, account, server, clock, monotonic):
        self.read, self.account, self.server = read, str(account), server
        self.clock, self.monotonic = clock, monotonic
        self.lock, self.read_lock = threading.Lock(), threading.Lock()
        self.cached = None
        self.pending, self.retry_at = False, 0

    def _prices(self, reply):
        if not isinstance(reply, dict) or str(reply.get('account')) != self.account or reply.get('server') != self.server:
            raise ValueError('VPS candle account identity is not confirmed')
        state = reply.get('candleLevels')
        if (not isinstance(state, dict) or state.get('snapshotApplied') is not True
                or not re.fullmatch(r'[a-f0-9]{64}', str(state.get('generation', '')))
                or not isinstance(state.get('levels'), list) or len(state['levels']) > 2000):
            raise ValueError('Current VPS candle generation is not acknowledged')
        prices, seen = {symbol: set() for symbol in TRADING_SYMBOLS}, set()
        for row in state['levels']:
            if (not isinstance(row, dict) or not re.fullmatch(r'[a-f0-9]{24}', str(row.get('id', '')))
                    or row['id'] in seen or type(row.get('revision')) is not int or not 1 <= row['revision'] <= 2**53-1):
                raise ValueError('Invalid VPS candle identity')
            seen.add(row['id'])
            if row.get('action') != 'upsert' or row.get('status') != 'ready' or row.get('symbol') not in prices:
                continue
            price = row.get('price')
            if (type(price) not in (int, float) or not math.isfinite(price) or price <= 0
                    or row.get('side') not in ('high', 'low') or row.get('tool') not in ('line', 'ray')):
                raise ValueError('Invalid confirmed VPS candle price')
            prices[row['symbol']].add(price)
        return dict(generation=state['generation'], prices={symbol: sorted(values) for symbol, values in prices.items()})

    def _refresh(self):
        with self.read_lock:
            try:
                value = self._prices(self.read())
                value.update(sourceAt=self.clock(), monotonicAt=self.monotonic())
                with self.lock:self.cached = value
                return copy.deepcopy(value)
            except Exception:
                # Explicit failed/uncertain proof cannot prolong old readiness.
                with self.lock:self.cached = None
                return None
            finally:
                with self.lock:self.retry_at = self.monotonic() + VPS_REFRESH_SECONDS

    def _background(self):
        try:self._refresh()
        finally:
            with self.lock:self.pending = False

    def view(self):
        start = False
        with self.lock:
            value = self.cached
            if value and not (0 <= self.clock()-value['sourceAt'] < VPS_LEASE_MS
                              and 0 <= self.monotonic()-value['monotonicAt'] < VPS_LEASE_MS/1000):
                self.cached = value = None
            if not self.pending and self.monotonic() >= self.retry_at:
                self.pending, start = True, True
            result = copy.deepcopy(value)
        if start:threading.Thread(target=self._background, name='iscc-vps-lt-proof', daemon=True).start()
        return result

    def current(self):
        # Entry admission does not rely on the display cache: a removed or
        # revised marker must disappear before an LT intent can be admitted.
        return self._refresh()


class LevelSnapshotStore:
    def __init__(self, file=None, clock=lambda:time.time()*1000, monotonic=time.monotonic, candle_source=None,
                 validate_profile=None):
        self.file = pathlib.Path(file) if file else None
        self.clock = clock
        self.monotonic = monotonic
        self.candle_source = candle_source
        self.validate_profile = validate_profile
        self.lock = threading.RLock()
        self.saved = None
        self.live_until = 0
        self.deadline = 0
        self.expired = True
        self.retired = []
        self.received_at = None
        self.digest = None
        self.mobile_profile = None
        self.profile_rejected = False
        if self.file and self.file.is_file():
            try:
                if self.file.is_symlink() or self.file.stat().st_size > MAX_BYTES+8192:
                    raise ValueError('Invalid persisted LT snapshot')
                record = json.loads(self.file.read_text(encoding='utf-8'))
                fields = {'snapshot', 'receivedAt', 'retiredSessions'}
                if not isinstance(record, dict) or not fields <= set(record) <= fields | {'mobileProfile','mobileProfileRejected'}:
                    raise ValueError('Invalid persisted LT record')
                payload = record['snapshot']
                # Validate the structure against its original timestamp, not
                # as a new publication; restart always marks it unavailable.
                self.saved = validate_snapshot(payload, payload['sentAt'])
                self.digest = hashlib.sha256(canonical(self.saved).encode()).hexdigest()
                self.received_at = record['receivedAt']
                retired = record['retiredSessions']
                if type(self.received_at) not in (int, float) or not math.isfinite(self.received_at) or not isinstance(retired, list) or len(retired)>64 or any(not isinstance(item, str) or not re.fullmatch(r'[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}', item) for item in retired):
                    raise ValueError('Invalid persisted LT metadata')
                self.retired = retired
                self.profile_rejected = self.validate_profile is not None and record.get('mobileProfileRejected') is True
                if self.validate_profile and 'mobileProfile' in record:
                    try:
                        self.validate_profile(record['mobileProfile'])
                        self.mobile_profile = record['mobileProfile']
                    except (ValueError, TypeError, KeyError):
                        self.profile_rejected = True
            except (OSError, ValueError, TypeError, KeyError):
                self.saved = None;self.digest = None;self.received_at = None;self.retired = []

    def _save(self, snapshot, received, retired, mobile_profile, profile_rejected):
        if not self.file:
            return
        self.file.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.file.with_name(self.file.name+'.'+uuid.uuid4().hex+'.incoming')
        try:
            fd = os.open(str(temporary), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, 'w', encoding='utf-8') as stream:
                record = dict(snapshot=snapshot, receivedAt=received, retiredSessions=retired)
                if mobile_profile is not None:
                    record['mobileProfile'] = mobile_profile
                if profile_rejected:
                    record['mobileProfileRejected'] = True
                json.dump(record, stream, allow_nan=False)
                stream.flush();os.fsync(stream.fileno())
            os.replace(temporary, self.file)
        finally:
            if temporary.exists():temporary.unlink()

    def accept(self, value):
        now = self.clock()
        payload = validate_snapshot(value, now)
        digest = hashlib.sha256(canonical(payload).encode()).hexdigest()
        with self.lock:
            retired = list(self.retired)
            if payload['sessionId'] in retired:
                raise ValueError('Retired LT publisher session')
            if self.saved:
                same = payload['sessionId'] == self.saved['sessionId']
                if same and payload['sequence'] == self.saved['sequence']:
                    if digest != self.digest:raise ValueError('LT sequence reused with different content')
                    return self.receipt()  # A replay does not renew freshness.
                if (same and payload['sequence'] < self.saved['sequence']) or payload['sentAt'] < self.saved['sentAt']:
                    raise ValueError('Older LT snapshot cannot replace the latest one')
                if not same:
                    retired = (retired+[self.saved['sessionId']])[-64:]
            profile = self.mobile_profile
            profile_rejected = self.profile_rejected
            if 'mobileProfile' in payload:
                profile_rejected = False
                try:
                    if not self.validate_profile:
                        raise ValueError('Mobile profile sync is disabled')
                    self.validate_profile(payload['mobileProfile'])
                    if profile != payload['mobileProfile']:
                        profile = payload['mobileProfile']
                except (TypeError, ValueError, KeyError):
                    # A rejected profile must not stop updates to existing LT groups.
                    profile_rejected = True
            self._save(payload, now, retired, profile, profile_rejected)
            self.saved, self.digest, self.received_at, self.retired = payload, digest, now, retired
            self.mobile_profile = profile
            self.profile_rejected = profile_rejected
            self.live_until = min(now+LEASE_MS, payload['sentAt']+LEASE_MS)
            self.deadline = self.monotonic()+max(0, self.live_until-now)/1000
            self.expired = False
            return self.receipt()

    def receipt(self):
        reply = dict(schema=SCHEMA, sessionId=self.saved['sessionId'], sequence=self.saved['sequence'])
        if self.validate_profile:
            reply.update(mobileProfileSync=True, mobileProfileId=(self.mobile_profile or {}).get('profileId'))
            if self.profile_rejected:
                reply.update(mobileProfileRejected=True, mobileProfileId=None)
        return reply

    def _desktop_view(self):
        with self.lock:
            now = self.clock()
            fresh = self.saved is not None and not self.expired and now < self.live_until and now >= self.saved['sentAt']-1000 and self.monotonic() < self.deadline
            if not fresh:self.expired = True
            return dict(schema=SCHEMA, available=fresh, sourceStatus='synced' if fresh else 'stale' if self.saved else 'missing',
                sequence=self.saved['sequence'] if self.saved else None,
                sourceAt=self.saved['sentAt'] if self.saved else None, receivedAt=self.received_at,
                expiresAt=self.live_until or None,
                groups=copy.deepcopy(self.saved['groups']) if self.saved else [])

    def _view(self, admission=False):
        desktop = self._desktop_view()
        if not self.candle_source:
            return desktop
        desktop.update(sourceAuthority='desktop', autonomyCapability='vps-candle-lt-v1')
        managed = [group for group in desktop['groups'] if group['source'] == 'tv-mt5-candles']
        if desktop['available'] or not managed:
            return desktop
        proof = self.candle_source.current() if admission else self.candle_source.view()
        if proof is None:
            return desktop
        # A publication arriving during the separate read wins immediately.
        latest = self._desktop_view()
        if latest['available']:
            return dict(latest, sourceAuthority='desktop', autonomyCapability='vps-candle-lt-v1')
        groups = []
        for group in latest['groups']:
            if group['source'] == 'tv-mt5-candles':
                groups.append(dict(group, levels=proof['prices'][group['symbol']]))
            else:
                # Manual lists still require their publisher. VPS candle
                # proof never silently authorizes an unrelated manual level.
                groups.append(dict(group, enabled=False, levels=[]))
        return dict(latest, available=True, sourceStatus='synced', groups=groups,
                    sourceAt=proof['sourceAt'], expiresAt=proof['sourceAt']+VPS_LEASE_MS,
                    sourceAuthority='vps-candles', autonomyCapability='vps-candle-lt-v1',
                    desktopSourceAt=latest['sourceAt'], candleGeneration=proof['generation'])

    def view(self):
        return self._view()

    def admission_view(self):
        return self._view(admission=True)


class LevelSyncEndpoint:
    def __init__(self, config, store):
        self.account, self.server = config['account'], config['server']
        self.store = store

    def handle(self, handler, route):
        if route.path != '/lt-levels':return False
        if route.query:raise ValueError('LT endpoint takes no query parameters')
        if handler.command == 'GET':
            values = dict(ltLevels=self.store.view())
        elif handler.command == 'POST':
            if handler.headers.get('Transfer-Encoding'):
                raise ValueError('Invalid LT transfer encoding')
            length = int(handler.headers.get('Content-Length', 0))
            if not 0 < length <= MAX_BYTES:raise ValueError('Invalid LT publication size')
            body = json.loads(handler.rfile.read(length))
            values = dict(ltReceipt=self.store.accept(body))
        else:raise ValueError('Unsupported LT operation')
        # This envelope describes the authenticated configuration namespace.
        # It deliberately makes no claim about native broker connectivity.
        handler.reply(200, dict(account=self.account, server=self.server, **values))
        return True


def create_level_sync(bridge, directory=None):
    current = getattr(bridge, 'lt_level_sync', None)
    if current is None:
        clock = lambda:time.time()*1000
        reader = getattr(bridge, 'candle_levels', None)
        source = VPSCandleSource(reader, bridge.config['account'], bridge.config['server'], clock, time.monotonic) if callable(reader) else None
        validate_profile = None
        if directory:
            try:
                mobile = json.loads((pathlib.Path(directory)/'mobile-config.json').read_text(encoding='utf-8-sig'))
            except (OSError, ValueError):
                mobile = {}
            if isinstance(mobile, dict) and mobile.get('enabled') is True and (mobile.get('entryConfig') or {}).get('autoSync') is True:
                from mobile_entries import validate_desktop_profile
                validate_profile = lambda profile: validate_desktop_profile(bridge, profile)
        store = LevelSnapshotStore(pathlib.Path(directory)/'lt-levels.json' if directory else None, clock=clock,
                                   candle_source=source, validate_profile=validate_profile)
        current = LevelSyncEndpoint(bridge.config, store)
        bridge.lt_level_sync = current
    return current
