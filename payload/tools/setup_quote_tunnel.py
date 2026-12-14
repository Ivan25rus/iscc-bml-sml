"""Install an independent, loopback-only forward for the ISCC quote stream."""
import os
from pathlib import Path
import plistlib
import subprocess

ROOT = Path(__file__).resolve().parents[1]
BASE = Path.home() / 'Library/Application Support/ISCC/secure-tunnel'
LABEL = 'local.iscc.quotes'
PLIST = Path.home() / 'Library/LaunchAgents' / (LABEL + '.plist')
CONFIG = BASE / 'quotes_config'


def quote_config(source, *, reads=False):
    forward = '  LocalForward 127.0.0.1:9443 127.0.0.1:9443'
    if source.splitlines().count(forward) != 1 or source.count('LocalForward') != 1:
        raise ValueError('Unexpected primary SSH forward')
    return source.replace(forward, forward.replace(':9443', ':19447' if reads else ':19446', 1)).rstrip('\n') + '\n  ControlMaster no\n  ControlPath none\n'


def install(*, reads=False):
    label = 'local.iscc.reads' if reads else LABEL
    config = BASE / 'reads_config' if reads else CONFIG
    plist = PLIST.with_name(label+'.plist') if reads else PLIST
    log = BASE / ('reads-runtime.log' if reads else 'quotes-runtime.log')
    source = (BASE / 'ssh_config').read_text()
    subprocess.run(['node', '-e', """
      const base = require('path').dirname(process.argv[1]);
      const recovery = require('./src/app/services/mt5-vps/tunnelRecovery').createTunnelRecovery(base);
      const cfg = require(base+'/config/mt5-vps.json');
      recovery.available(cfg).then(ok=>{
        if (!ok || new URL(cfg.endpoint).port !== '9443') process.exitCode=1;
      });
    """, str(BASE)], cwd=ROOT, check=True)
    if source != (BASE / 'ssh_config').read_text():
        raise RuntimeError('SSH profile changed')
    spec = dict(Label=label, RunAtLoad=True, KeepAlive=True, ThrottleInterval=3, Umask=63,
                ProgramArguments=['/usr/bin/ssh', '-N', '-T', '-F', str(config), 'iscc-transport'],
                StandardErrorPath=str(log))
    domain = f'gui/{os.getuid()}'
    created = []
    old_mask = os.umask(0o077)
    try:
        for path, data in [(config, quote_config(source,reads=reads).encode()), (plist, plistlib.dumps(spec))]:
            with path.open('xb') as f:
                created.append(path)
                f.write(data)
        subprocess.run(['/usr/bin/ssh', '-G', '-F', str(config), 'iscc-transport'],
                       stdout=subprocess.DEVNULL, check=True)
        with log.open('xb'):
            created.append(log)
        subprocess.run(['/bin/launchctl', 'bootstrap', domain, str(plist)], check=True)
    except Exception:
        for path in reversed(created):
            path.unlink()
        raise
    finally:
        os.umask(old_mask)


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--reads', action='store_true')
    install(reads=parser.parse_args().reads)
