"""Download Angel One 1-minute candles (2020-01-01 -> today) for EVERY NSE -EQ stock in the scrip master.
Output: data/intraday_1min/<SYMBOL>-EQ.parquet  (resumable: finished stocks are skipped; re-run the same command after any stop)
Usage:  python research/scripts/fetch_1min_all.py [--workers 2] [--rps 0.7] [--start 2020-01-01] [--limit 0] [--chunk 30]"""
import argparse, os, sys, time, threading, json
from datetime import datetime, timedelta
from pathlib import Path
import pandas as pd
from tqdm import tqdm
ROOT = Path(__file__).resolve().parent
import requests, pyotp
from SmartApi import SmartConnect
ap = argparse.ArgumentParser()
ap.add_argument('--workers', type=int, default=2); ap.add_argument('--rps', type=float, default=0.7, help='max total requests/sec')
ap.add_argument('--start', default='2020-01-01'); ap.add_argument('--chunk', type=int, default=30, help='days per request (Angel 1-min limit ~30)')
ap.add_argument('--out', default='', help='output folder (e.g. G:\\My Drive\\intraday_1min if Google Drive for Desktop is installed)')
ap.add_argument('--rclone', default='', help="rclone destination e.g. gdrive:intraday_1min -> each finished file is moved there and deleted locally")
ap.add_argument('--max-minutes', type=float, default=0, help='stop starting new stocks after this many minutes (for time-limited CI jobs)')
ap.add_argument('--symbols', default='', help='comma list e.g. RELIANCE-EQ,TCS-EQ (test)')
ap.add_argument('--limit', type=int, default=0, help='only first N stocks (for a test run)')
a = ap.parse_args()
OUT = Path(a.out) if a.out else ROOT / 'out'; OUT.mkdir(parents=True, exist_ok=True)
DONE = OUT / '_done.txt'; done = set(DONE.read_text().split()) if DONE.exists() else set()   # stocks finished (kept even after the files are moved/deleted)
import subprocess, shutil
if a.rclone and not shutil.which('rclone'): sys.exit('rclone not found. Install it from rclone.org and run: rclone config  (create a Google Drive remote)')
def get_session():
    o = SmartConnect(api_key=os.environ['ANGEL_API_KEY'])
    r = o.generateSession(os.environ['ANGEL_CLIENT_ID'], os.environ['ANGEL_PIN'], pyotp.TOTP(os.environ['ANGEL_TOTP_SECRET']).now())
    if not r.get('status'): raise ConnectionError(f'Login failed: {r}')
    return o
def _load_cache():
    return requests.get('https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json', timeout=120).json()
# the done-list lives on Drive so it survives between CI runs
if a.rclone: subprocess.run(['rclone', 'copyto', a.rclone + '/_done.txt', str(DONE)], capture_output=True); done = set(DONE.read_text().split()) if DONE.exists() else set()
tok = {r['symbol']: r['token'] for r in _load_cache() if r.get('exch_seg') == 'NSE' and r.get('symbol', '').endswith('-EQ')}
syms = sorted(x for x in tok if 'NSETEST' not in x)   # skip exchange test symbols
if a.symbols: syms = [x.strip() for x in a.symbols.split(',') if x.strip() in tok]
# most liquid first, so the most useful stocks finish earliest
import pandas as _pd
_c = _pd.read_csv(ROOT / 'turnover_order.csv'); _t = dict(zip(_c.symbol + '-EQ', _c.median_turnover_cr_2025.fillna(0)))
syms = sorted(syms, key=lambda x: -_t.get(x, 0))
isdone = lambda x: x in done or (OUT / f'{x}.parquet').exists()
todo = [x for x in syms if not isdone(x)]
if a.limit: todo = todo[:a.limit]
print(f'NSE EQ stocks: {len(syms)} | already done: {len([x for x in syms if isdone(x)])} | to fetch now: {len(todo)}', flush=True)
if not todo: print('Nothing left to download - all stocks are done.'); sys.exit(0)
s = get_session(); COLS = ['timestamp', 'open', 'high', 'low', 'close', 'volume']
T_START = time.time()
EARLIEST = datetime.strptime(a.start, '%Y-%m-%d')
lk = threading.Lock(); st = {'rate': a.rps, 'pause': 0.0, 'next': 0.0, 'errs': 0, 'ok': 0, 'relogin': 0.0}

def throttle():
    with lk:
        now = time.time(); t = max(now, st['next'], st['pause']); st['next'] = t + 1.0 / st['rate']
    if t > now: time.sleep(t - now)

def on_error(msg):
    with lk:
        st['errs'] += 1; st['ok'] = 0; st['rate'] = max(0.4, st['rate'] / 2)
        st['pause'] = max(st['pause'], time.time() + min(60, 3 * 2 ** min(st['errs'], 5)))
    tqdm.write(f'  [throttled: {msg[:70]} -> pausing, speed {st["rate"]:.2f} req/s]')

def on_ok():
    with lk:
        st['errs'] = 0; st['ok'] += 1
        if st['ok'] % 15 == 0: st['rate'] = min(a.rps, st['rate'] * 1.25)

def relogin():
    global s
    with lk:
        if time.time() - st['relogin'] < 30: return
        st['relogin'] = time.time()
        try: s = get_session()
        except Exception as e: tqdm.write(f'  [relogin failed: {e}]')

def call(params):
    for _ in range(12):
        throttle()
        try:
            r = s.getCandleData(params)
            if r.get('status') or r.get('data') is not None: on_ok(); return r
            msg = str(r.get('message', r)); low = msg.lower()
            if 'token' in low or 'session' in low or 'unauthor' in low: relogin(); on_error(msg); continue
            if not any(w in low for w in ('rate', 'access', 'limit', 'try again', 'denied')): on_ok(); return r   # genuine "no data"
            on_error(msg)
        except Exception as e:
            low = str(e).lower()
            if 'token' in low or 'unauthor' in low: relogin()
            on_error(str(e))
    raise RuntimeError('gave up after 12 attempts')

def one(sym):
    if a.max_minutes and time.time() - T_START > a.max_minutes * 60: raise TimeoutError('time budget used')
    end = datetime.now(); frames = []; empty_run = 0
    while end > EARLIEST:
        start = max(end - timedelta(days=a.chunk), EARLIEST)
        r = call({'exchange': 'NSE', 'symboltoken': tok[sym], 'interval': 'ONE_MINUTE',
                  'fromdate': start.strftime('%Y-%m-%d %H:%M'), 'todate': end.strftime('%Y-%m-%d %H:%M')})
        d = r.get('data')
        if d: frames.append(pd.DataFrame(d, columns=COLS)); empty_run = 0
        else:
            empty_run += 1
            if frames or empty_run >= 4: break      # ran past the start of this stock's available history
        end = start
    if not frames: return 0
    df = pd.concat(frames); df['timestamp'] = pd.to_datetime(df.timestamp).dt.tz_localize(None)
    df = df.drop_duplicates('timestamp').sort_values('timestamp').reset_index(drop=True)
    for c in ('open', 'high', 'low', 'close'): df[c] = df[c].astype('float32')
    df['volume'] = df['volume'].astype('int64')
    f = OUT / f'{sym}.parquet'; df.to_parquet(f, index=False)   # written only when the WHOLE stock succeeded
    if a.rclone:
        for k in range(5):
            r = subprocess.run(['rclone', 'move', str(f), a.rclone], capture_output=True, text=True)
            if r.returncode == 0: break
            time.sleep(10 * (k + 1))
        else: raise RuntimeError('rclone upload failed: ' + r.stderr[-120:])
    with lk:
        with open(DONE, 'a') as fh: fh.write(sym + '\n')
        if a.rclone: subprocess.run(['rclone', 'copyto', str(DONE), a.rclone + '/_done.txt'], capture_output=True)
    return len(df)

from concurrent.futures import ThreadPoolExecutor, as_completed
import signal
def _stop(*_): print('\nStopped by Ctrl+C. Finished stocks are saved; re-run the same command to resume.', flush=True); os._exit(0)
signal.signal(signal.SIGINT, _stop)
status = {}; rows_total = 0; t0 = time.time(); remaining = list(todo)
for rnd in range(1, 6):
    if not remaining: break
    failed = []
    bar = tqdm(total=len(remaining), desc=f'Pass {rnd}', unit='stock', dynamic_ncols=True,
               bar_format='{desc}: {percentage:5.1f}%|{bar}| {n_fmt}/{total_fmt} stocks [{elapsed}<{remaining}] {postfix}')
    with ThreadPoolExecutor(a.workers) as ex:
        futs = {ex.submit(one, x): x for x in remaining}
        for f in as_completed(futs):
            sym = futs[f]
            try: n = f.result(); status[sym] = 'ok' if n else 'no_data'; rows_total += n
            except TimeoutError: status[sym] = 'later'
            except Exception as e: status[sym] = 'failed'; failed.append(sym); tqdm.write(f'  FAILED {sym}: {str(e)[:80]}')
            bar.set_postfix_str(f'last={sym} rows={rows_total/1e6:.1f}M failed={len(failed)}'); bar.update(1)
    bar.close(); remaining = failed
    if remaining and rnd < 5 and not (a.max_minutes and time.time() - T_START > a.max_minutes * 60): print(f'Pausing 60s, then retrying {len(remaining)} failed stocks...', flush=True); time.sleep(60)
json.dump(status, open(OUT / '_status.json', 'w'), indent=1)
c = {k: sum(v == k for v in status.values()) for k in ('ok', 'no_data', 'failed')}
print(f'DONE in {(time.time()-t0)/60:.0f} min | saved {c["ok"]} | no data from broker {c["no_data"]} | still failed {c["failed"]}')
if remaining: print('Re-run the same command to retry:', ', '.join(remaining))
