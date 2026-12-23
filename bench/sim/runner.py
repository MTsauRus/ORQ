"""QA-911 local simulator runner: start/stop the provided generator and report counts only.

The generator itself stays in data/ohtsim (mounted read-only) and is run unchanged. Each run
writes to a new runs/<runId>/ folder that the agent already tails. This server never opens the
generated log files: progress comes from the generator's own stdout (its running total and the
per-file summary it prints on exit).

Why not count lines in the files: on a Windows (Docker Desktop) bind mount, a second reader next
to the agent made the generator lose about one second of appends (2026-10-26, QA-911 result).

Standard library only. Configuration comes from OHT_SIM_* environment variables (see Config).
"""
from __future__ import annotations

from dataclasses import dataclass
import datetime as dt
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import sys
import threading

PROFILES = ('peak', 'daily', 'idle')
SPEEDS = (0, 1, 10, 60)
DURATION_MIN_SEC = 10
DURATION_MAX_SEC = 6 * 3600  # summary API는 24시간까지. 창 여유를 더해도 한 번에 센다.
MARGIN_SEC = 10  # 시간 창 여유
STOP_GRACE_SEC = 15
MAX_BODY_BYTES = 4096
# 발생기 표준출력. 진행 줄과 종료 집계 줄에서 건수를 읽는다.
PROGRESS_RE = re.compile(r'누적 ([\d,]+)줄 ([\d.]+)MB')
SUMMARY_RE = re.compile(r'^\s+([A-Z][A-Z0-9_]*)\s+([\d,]+)줄\s+([\d.]+)MB\s*$')
RUN_FIELDS = {'vehicles', 'profile', 'speed', 'durationSec', 'seed', 'map', 'extraEvents', 'retainHours'}
# 2026-11-12 연속 발생: 지난 시간 파일을 지워 디스크를 묶는다(ohtsim --retain-hours). 0 = 지우지 않음(기본, 대조 실험).
RETAIN_HOURS_MAX = 24


@dataclass(frozen=True)
class Config:
    pyz: Path
    map_dir: Path
    runs_dir: Path
    state_dir: Path
    device_prefix: str
    max_vehicles: int
    python: str
    # ohtsim --workers(프로세스 수, 0=자동). 1 이면 코어 1개 — 대수가 많으면 실시간을 못 따라감(QA-915)
    workers: int = 1
    # QA-916: Rust 이식판(ohtsim-rs) 실행 파일. 주면 python + pyz 대신 이 파일을 같은 옵션으로 띄운다.
    # 출력 파일 · 콘솔 형식(진행 줄 · 종료 집계)이 Python 과 같아 아래 파서는 그대로다(2026-11-03 컨테이너에서 sha256 동일 확인).
    bin: Path | None = None

    @staticmethod
    def from_env(env=os.environ):
        raw_bin = env.get('OHT_SIM_BIN', '').strip()
        return Config(
            pyz=Path(env.get('OHT_SIM_PYZ', '/opt/ohtsim/ohtsim.pyz')),
            map_dir=Path(env.get('OHT_SIM_MAP_DIR', '/opt/ohtsim/map')),
            runs_dir=Path(env.get('OHT_SIM_RUNS', '/runs')),
            state_dir=Path(env.get('OHT_SIM_STATE', '/state')),
            device_prefix=env.get('OHT_SIM_DEVICE_PREFIX', 'OHT'),
            max_vehicles=int(env.get('OHT_SIM_MAX_VEHICLES', '1')),
            python=env.get('OHT_SIM_PYTHON', sys.executable),
            workers=_workers(env.get('OHT_SIM_WORKERS', '1')),
            bin=Path(raw_bin) if raw_bin else None,
        )

    @property
    def generator(self) -> str:
        return 'rust' if self.bin else 'python'

    @property
    def executable(self) -> Path:
        """The file whose presence means "generator available" (and whose mtime invalidates the version cache)."""
        return self.bin if self.bin else self.pyz

    def command(self) -> list[str]:
        """Argv prefix: [bin] for the Rust build, [python, pyz] for the Python zipapp."""
        return [str(self.bin)] if self.bin else [self.python, str(self.pyz)]

    @property
    def device_id(self):
        return f'{self.device_prefix}-0001'


WORKERS_MAX = 64


def _workers(raw: str) -> int:
    value = int(raw)
    if not 0 <= value <= WORKERS_MAX:
        raise ValueError(f'OHT_SIM_WORKERS must be 0..{WORKERS_MAX} (0 = auto), got {raw}')
    return value


class ApiError(Exception):
    def __init__(self, status, code, message, **extra):
        super().__init__(message)
        self.status = status
        self.code = code
        self.extra = extra


def utc_now():
    return dt.datetime.now(dt.timezone.utc)


def iso(t):
    return t.astimezone(dt.timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def parse_iso(s):
    return dt.datetime.fromisoformat(s.replace('Z', '+00:00'))


def validate(body, config, map_available):
    """Return normalized run parameters or raise ApiError(400 INVALID_RUN)."""
    def bad(message):
        raise ApiError(400, 'INVALID_RUN', message)

    if not isinstance(body, dict):
        bad('본문은 JSON 객체여야 합니다')
    unknown = sorted(set(body) - RUN_FIELDS)
    if unknown:
        bad('알 수 없는 항목: ' + ', '.join(unknown))

    def integer(name, default, low, high):
        value = body.get(name, default)
        if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
            bad(f'{name}: {low}~{high} 정수')
        return value

    def boolean(name, default):
        value = body.get(name, default)
        if not isinstance(value, bool):
            bad(f'{name}: true 또는 false')
        return value

    vehicles = integer('vehicles', 1, 1, config.max_vehicles)
    profile = body.get('profile', 'peak')
    if profile not in PROFILES:
        bad('profile: ' + ' · '.join(PROFILES))
    speed = body.get('speed', 1)
    if isinstance(speed, bool) or speed not in SPEEDS:
        bad('speed: ' + ' · '.join(map(str, SPEEDS)))
    if 'durationSec' not in body:
        bad('durationSec는 필수입니다')
    duration = integer('durationSec', None, DURATION_MIN_SEC, DURATION_MAX_SEC)
    seed = integer('seed', 1, 0, 2**31 - 1)
    use_map = boolean('map', False)
    if use_map and not map_available:
        bad('맵 파일이 없습니다')
    return {'vehicles': vehicles, 'profile': profile, 'speed': int(speed), 'durationSec': duration,
            'seed': seed, 'map': use_map, 'extraEvents': boolean('extraEvents', True),
            'retainHours': integer('retainHours', 0, 0, RETAIN_HOURS_MAX)}


def overlaps(a_from, a_to, b_from, b_to):
    return a_from < b_to and b_from < a_to


def allocate_window(now, speed, duration_sec, reserved):
    """Pick the generator start and the [from, to) event-time window counted for this run.

    Stored counts are looked up by device and event time, so windows of runs on the same device
    must not overlap. Real-time runs start now; faster runs are placed in the latest free past
    slot so that no record lands in the future.
    """
    now = now.replace(microsecond=0)
    margin = dt.timedelta(seconds=MARGIN_SEC)
    duration = dt.timedelta(seconds=duration_sec)
    if speed == 1:
        start = now
        window = (start - margin, start + duration + margin)
        blocking = [r for r in reserved if overlaps(*window, *r)]
        if blocking:
            wait = max(r[1] for r in blocking) - window[0]
            raise ApiError(409, 'WINDOW_OVERLAP', '이전 실행의 시간 창과 겹칩니다. 잠시 뒤 다시 시작하세요',
                           retryAfterSec=max(1, int(wait.total_seconds()) + 1))
        return start, window
    end = now
    while True:
        window = (end - duration - 2 * margin, end)
        blocking = [r for r in reserved if overlaps(*window, *r)]
        if not blocking:
            return window[0] + margin, window
        end = min(r[0] for r in blocking)


def build_args(config, params, run_dir, start, map_path):
    args = config.command() + ['--out', str(run_dir),
            '--vehicles', str(params['vehicles']), '--device-prefix', config.device_prefix,
            '--profile', params['profile'], '--speed', str(params['speed']),
            '--duration', f"{params['durationSec']}s", '--seed', str(params['seed']),
            # 컨테이너 시간대는 UTC로 고정한다(compose TZ=UTC). --start는 로컬 시각으로 읽힌다.
            '--start', start.astimezone(dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%S'),
            '--workers', str(config.workers), '--retain-hours', str(params.get('retainHours', 0))]
    if not params['extraEvents']:
        args.append('--no-extra-events')
    if params['map']:
        args += ['--map', str(map_path)]
    return args


class ProgressParser:
    """Reads the generator's stdout. Progress lines are redrawn with '\\r', so both '\\r' and '\\n' end a line.

    lines/mb: the generator's running total while it runs, the sum of its per-file summary after exit.
    If the output format changes and nothing matches, the counts stay None (shown as unknown).
    """

    def __init__(self):
        self.lock = threading.Lock()
        self.pending = b''
        self.lines = None
        self.mb = None
        self.files = {}

    def feed(self, chunk):
        with self.lock:
            parts = re.split(rb'[\r\n]', self.pending + chunk)
            self.pending = parts.pop()
            for raw in parts:
                self._line(raw.decode('utf-8', 'replace'))
            # 발생기는 진행 줄 앞에 '\r'을 붙여 다시 그린다. 최신 진행 줄은 다음 줄이 올 때까지 끝나지 않으므로
            # 미리 본다. 숫자 뒤에 '줄' · 'MB'가 붙어야 맞으므로 숫자가 잘린 줄은 맞지 않는다.
            if m := PROGRESS_RE.search(self.pending.decode('utf-8', 'ignore')):
                self.lines = int(m.group(1).replace(',', ''))
                self.mb = float(m.group(2))

    def close(self):
        with self.lock:
            if self.pending:
                self._line(self.pending.decode('utf-8', 'replace'))
                self.pending = b''

    def _line(self, text):
        if m := SUMMARY_RE.match(text):
            self.files[m.group(1)] = int(m.group(2).replace(',', ''))
        elif m := PROGRESS_RE.search(text):
            self.lines = int(m.group(1).replace(',', ''))
            self.mb = float(m.group(2))

    def snapshot(self):
        with self.lock:
            if self.files:
                return {'lines': sum(self.files.values()), 'mb': self.mb, 'source': 'summary',
                        'byFile': dict(self.files)}
            return {'lines': self.lines, 'mb': self.mb, 'source': 'progress' if self.lines is not None else None,
                    'byFile': None}


class Runner:
    def __init__(self, config, clock=utc_now):
        self.config = config
        self.clock = clock
        self.lock = threading.Lock()
        self.manifests = config.state_dir / 'runs'
        self.manifests.mkdir(parents=True, exist_ok=True)
        config.runs_dir.mkdir(parents=True, exist_ok=True)
        self.process = None
        self.parser = None
        self.run = None
        self.stop_requested = False
        self._version = (None, None)
        self._close_interrupted()
        history = self.history(1)
        self.run = history[0] if history else None

    # 상태 파일

    def _write(self, run):
        path = self.manifests / f"{run['runId']}.json"
        tmp = path.with_suffix('.tmp')
        tmp.write_text(json.dumps(run, ensure_ascii=False, indent=2), encoding='utf-8')
        os.replace(tmp, path)

    def history(self, limit=50):
        runs = []
        for path in sorted(self.manifests.glob('*.json'), reverse=True)[:limit]:
            try:
                runs.append(json.loads(path.read_text(encoding='utf-8')))
            except (OSError, ValueError):
                continue
        return runs

    def _close_interrupted(self):
        now = self.clock()
        for run in self.history(limit=10_000):
            if run['state'] == 'running':
                run.update(state='failed', reason='runner_restart', endedAt=iso(now))
                if run['params']['speed'] == 1:
                    # 발생기는 실행기와 함께 끝났다. 남은 시간까지 창을 잡아 두면 새 실시간 실행이 막힌다.
                    to = min(parse_iso(run['window']['to']), now.replace(microsecond=0) + dt.timedelta(seconds=MARGIN_SEC))
                    run['window']['to'] = iso(to)
                self._write(run)

    def _reserved(self, device_id):
        return [(parse_iso(r['window']['from']), parse_iso(r['window']['to']))
                for r in self.history(limit=10_000) if r['deviceId'] == device_id]

    # 발생기 정보

    def map_path(self):
        maps = sorted(self.config.map_dir.glob('*.xlsx')) if self.config.map_dir.is_dir() else []
        return maps[0] if maps else None

    def version(self):
        try:
            mtime = self.config.executable.stat().st_mtime
        except FileNotFoundError:
            return None
        if self._version[0] != mtime:
            out = subprocess.run(self.config.command() + ['--version'],
                                 capture_output=True, text=True, timeout=30).stdout
            first = out.strip().splitlines()[0] if out.strip() else ''
            match = re.fullmatch(r'\S+ (\S+)', first)
            self._version = (mtime, match.group(1) if match else first[:40])
        return self._version[1]

    def health(self):
        version = self.version()
        return {'available': version is not None, 'version': version, 'generator': self.config.generator,
                'executable': str(self.config.executable),
                'mapAvailable': self.map_path() is not None, 'deviceId': self.config.device_id,
                'maxVehicles': self.config.max_vehicles, 'workers': self.config.workers, 'profiles': list(PROFILES), 'speeds': list(SPEEDS),
                'durationSec': {'min': DURATION_MIN_SEC, 'max': DURATION_MAX_SEC}, 'marginSec': MARGIN_SEC}

    # 실행

    def start(self, body):
        version = self.version()
        if version is None:
            raise ApiError(503, 'SIM_UNAVAILABLE', f'발생기 파일이 없습니다({self.config.executable})')
        map_path = self.map_path()
        params = validate(body, self.config, map_path is not None)
        with self.lock:
            if self.process is not None:
                raise ApiError(409, 'RUN_ACTIVE', '이미 실행 중입니다', runId=self.run['runId'])
            now = self.clock()
            device_id = self.config.device_id
            start, window = allocate_window(now, params['speed'], params['durationSec'], self._reserved(device_id))
            run_id = f"run-{now.strftime('%Y%m%dT%H%M%SZ')}-{secrets.token_hex(2)}"
            run_dir = self.config.runs_dir / run_id
            run_dir.mkdir(parents=True)
            args = build_args(self.config, params, run_dir, start, map_path)
            run = {'runId': run_id, 'state': 'running', 'reason': None, 'deviceId': device_id,
                   'params': params, 'ohtsimVersion': version, 'args': args,
                   'startedAt': iso(now), 'endedAt': None, 'exitCode': None, 'simStart': iso(start),
                   'window': {'from': iso(window[0]), 'to': iso(window[1])},
                   'progress': {'lines': None, 'mb': None, 'source': None, 'byFile': None,
                                'updatedAt': iso(now)}}
            env = dict(os.environ, TZ='UTC', PYTHONUNBUFFERED='1')
            # 새 세션: 중지 신호를 발생기(와 그 하위 프로세스)에만 보낸다.
            self.process = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env,
                                            start_new_session=True)
            self.parser = ProgressParser()
            pump = threading.Thread(target=self._pump, daemon=True,
                                    args=(self.process.stdout, self.manifests / f'{run_id}.out', self.parser))
            pump.start()
            self.stop_requested = False
            self.run = run
            self._write(run)
            threading.Thread(target=self._wait, args=(self.process, pump), daemon=True).start()
            return dict(run)

    @staticmethod
    def _pump(stream, out_path, parser):
        """Copy the generator's stdout to the run's .out file and feed the progress parser."""
        with stream, out_path.open('wb') as out:
            while chunk := stream.read1(1 << 16):
                out.write(chunk)
                out.flush()
                parser.feed(chunk)
        parser.close()

    def _progress(self):
        return {**self.parser.snapshot(), 'updatedAt': iso(self.clock())}

    def _wait(self, process, pump):
        code = process.wait()
        pump.join(30)  # 종료 집계는 프로세스가 끝나며 마지막으로 출력된다
        with self.lock:
            run = self.run
            run['progress'] = self._progress()
            ended = self.clock()
            run['exitCode'] = code
            run['endedAt'] = iso(ended)
            if self.stop_requested:
                run['state'] = 'stopped'
                if run['params']['speed'] == 1:
                    # 실시간 실행은 중지 시각 뒤로 창을 잡아 둘 이유가 없다.
                    to = min(parse_iso(run['window']['to']),
                             ended.replace(microsecond=0) + dt.timedelta(seconds=MARGIN_SEC))
                    run['window']['to'] = iso(to)
            elif code == 0:
                run['state'] = 'finished'
            else:
                run['state'] = 'failed'
                run['reason'] = 'disk_low' if code == 3 else f'exit_{code}'
            self._write(run)
            self.process = None

    def current(self):
        with self.lock:
            if self.process is not None:
                self.run['progress'] = self._progress()
            return dict(self.run) if self.run else None

    def stop(self):
        with self.lock:
            process = self.process
            # 막 끝난 실행(종료 처리 직전)을 '중지됨'으로 바꾸지 않는다.
            if process is None or process.poll() is not None:
                raise ApiError(409, 'NO_ACTIVE_RUN', '실행 중인 발생기가 없습니다')
            self.stop_requested = True
            run_id = self.run['runId']
        threading.Thread(target=self._stop, args=(process,), daemon=True).start()
        return {'runId': run_id, 'state': 'stopping'}

    @staticmethod
    def _stop(process):
        # SIGINT(Ctrl+C)는 모아 둔 줄을 쓰고 끝난다. SIGTERM은 마지막 묶음을 잃어서 최후 수단으로만 쓴다.
        for sig, wait in ((signal.SIGINT, STOP_GRACE_SEC), (signal.SIGTERM, 5), (signal.SIGKILL, None)):
            try:
                os.killpg(process.pid, sig)
            except ProcessLookupError:
                return
            if wait is None:
                return
            try:
                process.wait(wait)
                return
            except subprocess.TimeoutExpired:
                continue


def make_handler(runner):
    routes = {
        ('GET', '/sim/v1/health'): lambda h: (200, runner.health()),
        ('GET', '/sim/v1/runs'): lambda h: (200, {'runs': runner.history()}),
        ('GET', '/sim/v1/runs/current'): lambda h: (200, {'run': runner.current()}),
        ('POST', '/sim/v1/runs'): lambda h: (201, runner.start(h.json_body())),
        ('POST', '/sim/v1/runs/current/stop'): lambda h: (202, runner.stop()),
    }

    class Handler(BaseHTTPRequestHandler):
        server_version = 'oht-sim-runner'

        def json_body(self):
            length = int(self.headers.get('Content-Length') or 0)
            if length > MAX_BODY_BYTES:
                raise ApiError(413, 'BODY_TOO_LARGE', f'본문은 {MAX_BODY_BYTES} byte 이하')
            try:
                return json.loads(self.rfile.read(length) or b'{}')
            except ValueError:
                raise ApiError(400, 'INVALID_RUN', '본문이 JSON이 아닙니다') from None

        def send(self, status, payload):
            data = json.dumps(payload, ensure_ascii=False).encode('utf-8')
            self.send_response(status)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Content-Length', str(len(data)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self.wfile.write(data)

        def dispatch(self, method):
            path = self.path.split('?', 1)[0]
            route = routes.get((method, path))
            try:
                if route is None:
                    if any(p == path for _, p in routes):
                        raise ApiError(405, 'METHOD_NOT_ALLOWED', f'{method} {path}')
                    raise ApiError(404, 'NOT_FOUND', path)
                self.send(*route(self))
            except ApiError as e:
                self.send(e.status, {'error': e.code, 'message': str(e), **e.extra})

        def do_GET(self):
            self.dispatch('GET')

        def do_POST(self):
            self.dispatch('POST')

        def log_message(self, fmt, *args):
            # 요청 줄만 남긴다. 본문·로그 내용은 찍지 않는다.
            sys.stderr.write('%s %s\n' % (self.log_date_time_string(), fmt % args))

    return Handler


def main():
    config = Config.from_env()
    port = int(os.environ.get('OHT_SIM_PORT', '8090'))
    server = ThreadingHTTPServer(('0.0.0.0', port), make_handler(Runner(config)))
    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown).start())
    print(f'oht-sim-runner :{port} device={config.device_id} generator={config.generator} executable={config.executable}', flush=True)
    server.serve_forever()


if __name__ == '__main__':
    main()
