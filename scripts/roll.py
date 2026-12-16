"""Prepare a time-bounded dataset for one model. Keep weather grids out of Git."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import json
import os
import re
import sys
import subprocess
from http.client import HTTPException
import zlib
import tarfile
import time

sys.path.insert(0, str(Path.cwd() / 'scripts'))
from forecast import instant, stamp, SOURCE, MODELS, UPPER, grid_window, surface_fields, upper_fields, MISSING
from package_pages import prepared_json, prepared_assets, prepared_values
from point_blocks import point_assets
from update_maps import fully_prepared
import model_feed

KEY = 'msm'
STEP = timedelta(hours=3 if KEY == 'msm' else 6)
COUNT = 512
TARGET = 900_000_000
CATALOG_LIMIT = 128_000
INVENTORY_LIMIT = 16_000_000
WINDOW = timedelta(days=128 if KEY == 'gsm' else 6)
HOST = 'https://bousai-wx-lab.github.io/'
HERE = HOST + KEY + '-data/'
VIEWER = HOST + 'weather-model-viewer/'
ROOT = Path(__file__).resolve().parents[1]
LIMIT = 995_000_000
OBJECT = re.compile(r'(?:[a-zA-Z0-9-]+\.(?:json|bin)|ifs-[0-9]{10}-[a-z_]+_[0-9]{2,4}hPa\.om)')


def serialize(x):
    return (json.dumps(x, separators=(',', ':')) + '\n').encode()


def digest(raw):
    return sha256(raw).hexdigest()


def checked_run(run):
    dt = instant(run)
    if stamp(dt) != run or dt.minute or dt.hour % (STEP.seconds // 3600) or dt > datetime.now(timezone.utc):
        raise ValueError('Invalid forecast initialization')
    return dt


def hashed(value):
    if not isinstance(value, str) or not re.fullmatch('[a-f0-9]{64}', value):
        raise ValueError('Invalid hash')
    return value


def read(url, limit, expected=None):
    if not url.startswith((HERE, VIEWER)) or not 0 < limit <= 90_000_000:
        raise ValueError('Invalid asset')
    for attempt in range(3):
        try:
            sep = '&' if '?' in url else '?'
            target = url + (sep + 'retry=' + str(attempt) if attempt else '')
            with urlopen(Request(target, headers={'Cache-Control': 'no-cache'}), timeout=40) as r:
                if r.geturl() != target or r.status != 200:
                    raise ValueError('Unexpected response')
                raw = r.read(limit + 1)
            if not 0 < len(raw) <= limit or expected and digest(raw) != expected:
                raise ValueError('Wrong asset')
            return raw
        except (OSError, ValueError):
            if attempt == 2:
                raise
            time.sleep(1 + attempt)


def catalog(raw):
    index = prepared_json(raw)
    items = index['runs']
    if index['key'] != KEY or not 1 <= len(items) <= COUNT:
        raise ValueError('Unexpected catalog')
    result = {}
    for item in items:
        checked_run(item['run'])
        result[item['run']] = dict(run=item['run'], maps=hashed(item['maps']), columns=hashed(item['columns']))
    if len(result) != len(items) or list(result) != sorted(result, reverse=True):
        raise ValueError('Invalid catalog order')
    return result


def live():
    # All four catalogs are now live. A missing response must not discard history.
    return catalog(read(HERE + 'runs.json', CATALOG_LIMIT))


def inspect_pair(maps, cols, expected=None):
    m = prepared_json(maps)['models'][KEY]
    c = prepared_json(cols)
    checked_run(m['run'])
    if expected and m['run'] != expected:
        raise ValueError('Unexpected run')
    return m, c


def snapshot(expected=None):
    '''Use our own last successful publication, never an empty data set.'''
    # A successful Pages deployment may still serve the earlier catalog.
    # Allow one cache lifetime between waves, never accept another snapshot.
    attempts = 25 if expected and os.environ.get('PHASE') == 'finish' else 8
    for attempt in range(attempts):
        try:
            suffix = f'?snapshot={expected}-{attempt}' if expected and attempt else ''
            raw = read(HERE + 'release.json' + suffix, INVENTORY_LIMIT)
            site = HERE
        except HTTPError as error:
            # Migrate once, only while the original verified release is live.
            if error.code != 404 or os.environ.get('GITHUB_EVENT_NAME') != 'push':
                raise
            raw = read(VIEWER + 'release.json', 750_000)
            site = VIEWER
        index = json.loads(raw)
        if site == VIEWER:
            if index.get('commit') != '2eb1fcfe47cf16e3a2a06f2bd6b982ceec65d8eb':
                raise ValueError('Missing migration source')
        elif index.get('version') != 1 or index.get('key') != KEY:
            raise ValueError('Unexpected data site')
        if not expected or digest(raw) == expected:
            return site, digest(raw), index
        if attempt + 1 < attempts:
            time.sleep(min(30, 5 * (attempt + 1)) if attempts > 8 else 5)
    raise ValueError('Unexpected deployment while building')


def reader(site, index, cache=None):
    def previous(name, limit):
        if not OBJECT.fullmatch(name):
            raise ValueError('Invalid object name')
        ref = index['files'].get('data/' + name)
        if not ref:
            return None
        size = ref['bytes']
        if not 0 < size <= limit:
            raise ValueError('Oversized object')
        sha = hashed(ref['sha256'])
        if cache:
            old = cache / name
            if old.is_file() and not old.is_symlink() and old.stat().st_size == size:
                raw = old.read_bytes()
                if digest(raw) == sha:
                    return raw
        raw = read(site + 'data/' + name, size, sha)
        if len(raw) != size:
            raise ValueError('Wrong previous size')
        return raw
    return previous


def entries(index, site):
    if site == VIEWER:
        return live()
    ref = index['files']['runs.json']
    expected = hashed(ref['sha256'])
    for attempt in range(5):
        try:
            suffix = f'?catalog={expected}-{attempt}' if attempt else ''
            return catalog(read(HERE + 'runs.json' + suffix, CATALOG_LIMIT, expected))
        except ValueError:
            if attempt == 4:
                raise
            time.sleep(10)


def refs(m, c):
    for frame in m['frames'].values():
        for ref in frame.values():
            size = ref['bytes']
            if type(size) is not int or not 0 < size < 16_000_000:
                raise ValueError('Bad map length')
            yield 'prepared-', hashed(ref['sha']), size
    for which in ['upper', 'surface']:
        part = c[which]
        yield 'columns-', hashed(part['sha']), sum(p[0] for p in part['parts'])


def load_run(run, path, origin, maps, cols):
    m, c = inspect_pair(maps, cols, run)
    if not fully_prepared(KEY, m, c):
        raise ValueError('Incomplete initialization')
    (path / f'prepared-{KEY}.json').write_bytes(maps)
    (path / f'columns-{KEY}.json').write_bytes(cols)

    def get_one(job):
        prefix, expected, limit = job
        name = prefix + expected + '.bin'
        target = path / name
        if (target.is_file() and not target.is_symlink() and target.stat().st_size == limit
                and digest(target.read_bytes()) == expected):
            return
        if target.is_symlink():
            raise ValueError('No links')
        target.write_bytes(read(origin + 'data/' + name, limit, expected))

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(get_one, refs(m, c)))


def verified(run, path):
    maps = prepared_assets(path, KEY)
    name = f'prepared-{KEY}.json'
    m = prepared_json(maps[name])['models'][KEY]
    cols = point_assets(path, KEY, m, run)
    cn = f'columns-{KEY}.json'
    if m['run'] != run or not fully_prepared(KEY, m, prepared_json(cols[cn])):
        raise ValueError('Unverified forecast')
    mhash, chash = digest(maps[name]), digest(cols[cn])
    maps['prepared-' + mhash + '.json'] = maps.pop(name)
    cols['columns-' + chash + '.json'] = cols.pop(cn)
    return dict(run=run, maps=mhash, columns=chash), {**maps, **cols}


def restore(run, ref, path):
    def get_index(prefix, code, limit):
        old = path / (prefix + KEY + '.json')
        if old.is_file() and not old.is_symlink() and old.stat().st_size <= limit:
            raw = old.read_bytes()
            if digest(raw) == code:
                return raw
        return read(HERE + 'data/' + prefix + code + '.json', limit, code)

    load_run(run, path, HERE, get_index('prepared-', ref['maps'], 160_000),
             get_index('columns-', ref['columns'], 900_000))


def package_data(entries, files, live_files, commit, limited=False):
    if not re.fullmatch('[a-f0-9]{40}', commit):
        raise ValueError('Invalid deployment revision')
    items = {'index.html': (ROOT / 'index.html').read_bytes(),
             'runs.json': serialize(dict(version=1, key=KEY, runs=list(entries.values())))}
    if catalog(items['runs.json']) != entries:
        raise ValueError('Catalog cannot be read back')
    for name, raw in files.items():
        match = re.fullmatch(r'(?:prepared|columns)-([a-f0-9]{64})\.(?:json|bin)', name)
        if not match or digest(raw) != match[1]:
            raise ValueError('Invalid object')
        items['data/' + name] = raw
    # The active map, its previous selection and the history share objects.
    # Only validated outputs of the model builder may enter this mapping.
    for name, raw in live_files.items():
        if not OBJECT.fullmatch(name):
            raise ValueError('Invalid live name')
        if items.setdefault('data/' + name, raw) != raw:
            raise ValueError('Conflicting data')
    records = {name: dict(bytes=len(items[name]), sha256=digest(items[name])) for name in sorted(items)}
    items['release.json'] = serialize(dict(version=1, key=KEY, commit=commit, files=records, atCapacity=int(limited)))
    if len(items['release.json']) > INVENTORY_LIMIT:
        raise ValueError('Inventory too large')
    return items


def archive_size(sizes):
    # USTAR has two directory entries and two end blocks, padded to 10 KiB.
    blocks = 4 + sum(1 + (size + 511) // 512 for size in sizes)
    return ((blocks + 19) // 20) * 10240


def pack(path, items):
    size = archive_size(map(len, items.values()))
    if size >= LIMIT:
        raise ValueError('Archive would exceed size limit')
    with tarfile.open(path, 'w', format=tarfile.USTAR_FORMAT) as tar:
        for d in ['.', './data']:
            record = tarfile.TarInfo(d)
            record.type = tarfile.DIRTYPE
            record.mode = 0o755
            tar.addfile(record)
        for name, raw in sorted(items.items()):
            record = tarfile.TarInfo('./' + name)
            record.size = len(raw)
            record.mode = 0o644
            tar.addfile(record, BytesIO(raw))
    if path.stat().st_size != size or size >= LIMIT:
        raise ValueError('Archive exceeds size limit')
    with tarfile.open(path, 'r:') as tar:
        if tar.getnames() != ['.', './data'] + ['./' + n for n in sorted(items)]:
            raise ValueError('Unexpected archive member')
        members = {member.name: member for member in tar.getmembers()}
        for name, raw in items.items():
            member = members['./' + name]
            if not member.isfile() or member.size != len(raw) or tar.extractfile(member).read() != raw:
                raise ValueError('Failed archive verification')
    print('Verified', KEY, len(catalog(items['runs.json'])), 'cycles', len(items), 'files', path.stat().st_size, 'bytes')

def output(key, value):
    with open(os.environ['GITHUB_OUTPUT'], 'a') as f:
        print(f'{key}={json.dumps(value,separators=(",",":")) if not isinstance(value,str) else value}', file=f)


def site_size(index):
    return len(serialize(index)) + sum(entry['bytes'] for entry in index['files'].values())


def estimates(start):
    # Used only to bound upstream work. Admission uses exact bytes, including
    # the inventory, the current forecast, shared files and tar alignment.
    long = start.hour % 12 == 0
    return {'msm': 94_000_000 if long else 48_000_000,
            'gsm': 3_130_000 if long else 1_590_000,
            'gfs': 76_000_000,
            'ecmwf': 158_000_000 if long else 110_000_000}[KEY]


def backfill(previous, index, bulk, head=None, extend=True):
    # A skipped run replaces older blocks: it does not need spare room in
    # the old site. Include jumps since the last completed publication.
    start = checked_run(max(head or max(previous), max(previous)))
    oldest = checked_run(min(previous))
    now = datetime.now(timezone.utc)
    gaps = []
    for step in range(1, COUNT):
        dt = start - step * STEP
        if dt <= oldest or now - dt > WINDOW:
            break
        run = stamp(dt)
        if run not in previous:
            gaps.append(run)

    size = site_size(index)
    can_extend = extend and size <= TARGET and (bulk or not index.get('atCapacity'))
    if gaps:
        # Bound a catch-up after an outage. Never prefer a tail extension
        # over a hole between two available forecasts.
        return gaps[:40 if KEY == 'gsm' else 14]
    if not can_extend:
        return []

    used = archive_size([len(serialize(index)), *(i['bytes'] for i in index['files'].values())])
    planned = []
    cap = (COUNT if KEY == 'gsm' else 14) if bulk else (4 if KEY == 'gsm' else 1)
    for step in range(1, COUNT):
        dt = oldest - step * STEP
        if now - dt > WINDOW or start - dt >= COUNT * STEP:
            break
        run = stamp(dt)
        estimate = estimates(dt)
        if used + estimate * .95 >= LIMIT:
            break
        planned.append(run)
        size += estimate
        used += estimate + (100_000 if KEY == 'gsm' else 500_000)
        if size > TARGET or len(planned) >= cap:
            break
    return planned


def plan(fill):
    site, snapshot_id, index = snapshot()
    previous = entries(index, site)
    state = model_feed.inspect(KEY, reader(site, index))
    fresh = state['changed']
    rollout = index['commit'] != os.environ['GITHUB_SHA']
    bulk = fill or rollout and os.environ.get('GITHUB_EVENT_NAME') == 'push'
    # The incoming run is built by the live pipeline. Repair earlier
    # skipped runs even on the same invocation as a new arrival.
    head = (state.get('native') or state['old'])['run']
    missing = backfill(previous, index, bulk, head, extend=bulk or not fresh)
    width = 10 if KEY == 'gsm' else 1
    groups = [','.join(missing[i:i+width]) for i in range(0, len(missing), width)]
    print('Latest', KEY, state['old']['run'], 'pending', state['pending'],
          'history', len(previous), 'requested', len(missing))
    output('gaps', groups)
    output('changed', bool(fresh or rollout or missing))
    output('previous', snapshot_id)


def seed_cycle(run, destination):
    from tempfile import TemporaryDirectory
    from seed import prepare
    start = checked_run(run)
    if datetime.now(timezone.utc) - start > WINDOW:
        raise ValueError('Outside initialization window')
    destination.mkdir(parents=True, exist_ok=True)
    # Never expose a partial directory to another worker or to the uploader.
    with TemporaryDirectory(dir=destination.parent) as tmp:
        path = Path(tmp) / 'cycle'
        path.mkdir()
        try:
            prepare(KEY, run, path)
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as err:
            print('Missing source for', KEY, run, type(err).__name__)
            return False
        row, assets = verified(run, path)
        expected = {k for k in assets if k.endswith('.bin')} | {f'prepared-{KEY}.json', f'columns-{KEY}.json'}
        if set(p.name for p in path.iterdir()) != expected:
            raise ValueError('Unlisted file')
        path.rename(destination / start.strftime('%Y%m%d%H'))
    print('Verified history', KEY, row['run'], len(assets))
    return True


def seed_group(group, destination):
    runs = group.split(',')
    if len(runs) > (10 if KEY == 'gsm' else 1) or len(set(runs)) != len(runs):
        raise ValueError('Invalid history batch')
    done = sum(seed_cycle(run, destination) for run in runs)
    output('prepared', bool(done))
    print('Verified cycles', done, 'of', len(runs))


def previous_aliases(active, row, files):
    maps = f'prepared-{KEY}.json'
    active[f'prepared-{KEY}-previous.json'] = files['prepared-' + row['maps'] + '.json']
    active[f'columns-{KEY}-previous.json'] = files['columns-' + row['columns'] + '.json']
    inventory = prepared_json(active[maps])
    inventory['previousRun'] = row['run']
    active[maps] = serialize(inventory)


class Budget:
    """Count each unique file once and predict the exact packed size in linear time."""

    def __init__(self, active):
        self.sizes = {}
        self.total = self.blocks = 0
        self.inventory = len(serialize(dict(version=1, key=KEY, commit='0'*40, files={}, atCapacity=0))) - 1
        self.catalog = len(serialize(dict(version=1, key=KEY, runs=[])))
        self.count = 0
        self.add('index.html', (ROOT / 'index.html').stat().st_size)
        for name, raw in active.items():
            self.add('data/' + name, len(raw))

    def add(self, name, length):
        self.sizes[name] = length
        self.total += length
        self.blocks += 1 + (length + 511) // 512
        self.inventory += record_length(name, length)

    def accept(self, row, assets):
        new = {}
        for name, raw in assets.items():
            path = 'data/' + name
            if path in self.sizes:
                if self.sizes[path] != len(raw):
                    raise ValueError('Conflicting object length')
            else:
                new[path] = len(raw)
        catalog_bytes = self.catalog + len(serialize(row)) - (not self.count)
        inventory = self.inventory + record_length('runs.json', catalog_bytes)
        inventory += sum(record_length(n, size) for n, size in new.items())
        extra = list(new.values()) + [catalog_bytes, inventory]
        blocks = self.blocks + 4 + sum(1 + (n + 511) // 512 for n in extra)
        archive = ((blocks + 19) // 20) * 10240
        if archive >= LIMIT or inventory > INVENTORY_LIMIT or catalog_bytes > CATALOG_LIMIT:
            return False
        self.public_bytes = self.total + sum(extra)
        self.archive_bytes = archive
        for path, n in new.items():
            self.add(path, n)
        self.catalog = catalog_bytes
        self.count += 1
        return True


def record_length(path, size):
    # Size of one entry and its separating comma. Hashes have fixed width.
    return len(serialize({path: dict(bytes=size, sha256='0'*64)})) - 2


# The 3D viewer uses the native FT3 pair, including 16 levels. Its seven-day
# window is independent of the much larger complete runs in runs.json.
FT3_GRID = grid_window(KEY)[0]
FT3_GROUND = {'precipitation'} | {spec[0] for field, spec in surface_fields(KEY).items() if field not in ('snow', 'shortwave')}
FT3_AIR = {f'{spec[0]}_{level}hPa' for level in UPPER[KEY][3] for spec in upper_fields(level).values()}
FT3_LIMIT = 32_000
PHASE_LIMIT = 220_000


def ft3_read(url, limit):
    # An optional hint must never tie up a normal forecast build for minutes.
    with urlopen(Request(url, headers={'Cache-Control': 'no-cache'}), timeout=5) as response:
        if response.geturl() != url or response.status != 200:
            raise ValueError('Unexpected FT3 response')
        data = response.read(limit + 1)
    if not 0 < len(data) <= limit:
        raise ValueError('Invalid FT3 size')
    return data


def ft3_ready(start):
    for domain, fields, step in ((MODELS[KEY][0], FT3_GROUND, timedelta(hours=1)),
                                 (UPPER[KEY][0], FT3_AIR, STEP)):
        meta = json.loads(ft3_read(f'{SOURCE}/{domain}/{start:%Y/%m/%d/%H00Z}/meta.json', 150_000))
        names = meta['variables']
        if (meta.get('completed') is not True or instant(meta['reference_time']) != start
                or not isinstance(names, list) or not all(re.fullmatch('[a-zA-Z0-9_]+', n) for n in names)
                or not fields.issubset(names) or not 1 <= len(meta['valid_times']) <= 120):
            return False
        times = [instant(t) for t in meta['valid_times']]
        if (times[0] < start or start + STEP not in times
                or any(b - a != step for a, b in zip(times, times[1:]))):
            return False
    return True


def phase_header(run, end):
    return f'msm-ft3-v1 {run} {end}\n'.encode('ascii')


def phase_plane(raw, run, end):
    # Only frames already verified by prepared_assets enter this path.
    width, height = FT3_GRID[4:]
    stream = zlib.decompressobj()
    data = stream.decompress(raw, 4096 + width * height * 22)
    if not stream.eof or stream.unused_data:
        raise ValueError('Invalid FT3 surface')
    head, body = data.split(b'\n', 1)
    meta = prepared_json(head)
    names = meta.pop('names')
    if meta != dict(version=1, key=KEY, run=run, end=end, grid=FT3_GRID, kind='surface'):
        raise ValueError('Mismatched FT3 surface')
    fields = prepared_values(body, names, width, height)
    checksum = sha256(fields['rain'].astype('<i2', copy=False).tobytes())
    checksum.update(fields['temperature'].astype('<i2', copy=False).tobytes())
    values = fields['precipitation_phase']
    values[values == MISSING] = 255
    blob = zlib.compress(phase_header(run, end) + values.astype('u1').tobytes())
    return dict(bytes=len(blob), sha256=digest(blob), inputs=checksum.hexdigest()), blob


def ft3_previous(index, cache, path, limit):
    ref = index['files'][path]
    size = ref['bytes']
    if type(size) is not int or not 0 < size <= limit:
        raise ValueError('Invalid FT3 record')
    expected = hashed(ref['sha256'])
    local = cache / Path(path).name
    if not local.is_symlink() and local.is_file() and local.stat().st_size == size:
        data = local.read_bytes()
        if digest(data) == expected:
            return data
    data = ft3_read(HERE + path + '?v=' + expected, size)
    if len(data) != size or digest(data) != expected:
        raise ValueError('Invalid FT3 object')
    return data


def ft3_assets(items, index, cache, now):
    latest = now.replace(hour=now.hour // 3 * 3, minute=0, second=0, microsecond=0)
    times = [latest - i * STEP for i in range(56)]
    old = {}
    optional_errors = (HTTPException, OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError, zlib.error)
    if 'ft3.json' in index['files']:
        try:
            previous = prepared_json(ft3_previous(index, cache, 'ft3.json', FT3_LIMIT))
            if previous['key'] == KEY and previous['grid'] == FT3_GRID and len(previous['runs']) <= 56:
                old = {row['run']: row for row in previous['runs']}
        except optional_errors:
            print('Rechecking FT3 availability')
    # A partial first wave may include FT3 before its complete run enters history.
    refs = {r['run']: 'data/prepared-' + r['maps'] + '.json' for r in catalog(items['runs.json']).values()}
    active = 'data/prepared-msm.json'
    refs[prepared_json(items[active])['models'][KEY]['run']] = active
    deadline = time.monotonic() + 30

    def one(start):
        run, end = stamp(start), stamp(start + STEP)
        cached = old.get(run, {})
        known = cached.get('end') == end
        try:
            if not known and (time.monotonic() >= deadline or not ft3_ready(start)):
                return None
        except optional_errors:
            return None
        row = dict(run=run, end=end)
        try:
            if run in refs:
                model = prepared_json(items[refs[run]])['models'][KEY]
                frame = model['frames'][end]
                if model['run'] != run or 'upper' not in frame:
                    return row, None
                raw = items['data/prepared-' + hashed(frame['surface']['sha']) + '.bin']
                ref, blob = phase_plane(raw, run, end)
            elif known and 'phase' in cached and time.monotonic() < deadline:
                # Carry compact classifications even after the full maps age out.
                ref = cached['phase']
                code = hashed(ref['sha256'])
                hashed(ref['inputs'])
                blob = ft3_previous(index, cache, 'data/phase-' + code + '.bin', PHASE_LIMIT)
                if (set(ref) != {'bytes', 'sha256', 'inputs'} or len(blob) != ref['bytes']
                        or digest(blob) != code):
                    raise ValueError('Wrong FT3 plane')
            else:
                return row, None
            if len(blob) <= PHASE_LIMIT:
                row['phase'] = ref
                return row, blob
        except optional_errors:
            pass  # This viewer can classify the exact same native data locally.
        return row, None

    with ThreadPoolExecutor(max_workers=6) as pool:
        return [pair for pair in pool.map(one, times) if pair]


def include_ft3(items, pairs, staged):
    # Admit optional objects only after the normal history has its full budget.
    # Count their inventory records and tar padding, newest classifications first.
    if not pairs:
        return
    rows = [row for row, _ in pairs]
    release = prepared_json(items['release.json'])
    additions = {'data/phase-' + row['phase']['sha256'] + '.bin': blob
                 for row, blob in pairs if blob is not None}
    while True:
        additions['ft3.json'] = serialize(dict(version=1, key=KEY, grid=FT3_GRID, runs=rows))
        records = {name: dict(bytes=len(raw), sha256=digest(raw)) for name, raw in additions.items()}
        inventory = serialize(dict(release, files={**release['files'], **records}))
        sizes = [len(v) for k, v in items.items() if k != 'release.json']
        if (len(additions['ft3.json']) <= FT3_LIMIT and len(inventory) <= INVENTORY_LIMIT and
                archive_size([*sizes, len(inventory), *map(len, additions.values())]) < LIMIT):
            items.update(additions)
            items['release.json'] = inventory
            for path, raw in additions.items():
                (staged / Path(path).name).write_bytes(raw)
            print('FT3 availability', len(rows), 'classifications', len(additions) - 1)
            return
        for row in reversed(rows):
            if 'phase' in row:
                del additions['data/phase-' + row.pop('phase')['sha256'] + '.bin']
                break
        else:
            return


def build(work):
    phase = os.environ['PHASE']
    site, snapshot_id, index = snapshot(hashed(os.environ['EXPECTED']))
    previous = entries(index, site)
    store = work / 'stored'
    if store.is_symlink() or (store / 'live').is_symlink():
        raise ValueError('Invalid cache')
    target = work / 'active'
    result = model_feed.build(
        KEY, target, reader(site, index, store / 'live'), phase, site == VIEWER)
    if result is None:
        if phase != 'finish':
            raise ValueError('No live selection')
        return
    active, model, complete, more = result
    maps, columns = f'prepared-{KEY}.json', f'columns-{KEY}.json'
    run = model['run']
    # A current complete run is promoted immediately. An incoming partial
    # run cannot displace a completed cycle, including during source outages.
    current = {run: dict(run=run, maps=digest(active[maps]), columns=digest(active[columns]))} if complete else {}
    if run < max(previous):
        raise ValueError('Active forecast is behind its own history')
    entries_out, files = {}, {}
    staged = work / 'stage'
    staged.mkdir()
    # The active forecast is authoritative even if the source changed
    # between planning and building. Only import strictly earlier cycles.
    seeds = {}
    folder = work / 'seed'
    if folder.is_dir():
        for child in folder.iterdir():
            if not re.fullmatch('[0-9]{10}', child.name) or child.is_symlink() or not child.is_dir():
                raise ValueError('Unexpected imported cycle')
            dt = datetime.strptime(child.name, '%Y%m%d%H').replace(tzinfo=timezone.utc)
            candidate = stamp(dt)
            checked_run(candidate)
            if candidate < run and candidate not in previous:
                seeds[candidate] = child

    budget = None
    limited = False
    for stamp_text in sorted(set(current) | set(previous) | set(seeds), reverse=True):
        if len(entries_out) == COUNT or budget and budget.public_bytes > TARGET:
            break
        name = checked_run(stamp_text).strftime('%Y%m%d%H')
        cache = store / name
        if stamp_text in current:
            source = target
        elif stamp_text in previous:
            if cache.is_symlink():
                raise ValueError('Cache path must not be a link')
            cache.mkdir(parents=True, exist_ok=True)
            restore(stamp_text, previous[stamp_text], cache)
            source = cache
        else:
            source = seeds[stamp_text]
        row, assets = verified(stamp_text, source)
        if budget is None:
            if not complete:
                if stamp_text >= run:
                    raise ValueError('Partial cycle would replace completed forecast')
                previous_aliases(active, row, assets)
            budget = Budget(active)
        if not budget.accept(row, assets):
            if not entries_out:
                raise ValueError('The latest verified forecast cannot fit')
            # Stop at the first size rejection. Skipping to a shorter,
            # older run would create a hole in the retained history.
            limited = True
            break
        entries_out[stamp_text] = row
        files.update(assets)
        out = staged / name
        out.mkdir()
        for path in [maps, columns]:
            (out / path).write_bytes((source / path).read_bytes())
        for path, raw in assets.items():
            if path.endswith('.bin'):
                (out / path).write_bytes(raw)
    if not entries_out or max(entries_out) < max(previous):
        raise ValueError('Publication would lose the last completed cycle')
    items = package_data(entries_out, files, active, os.environ['GITHUB_SHA'], limited)
    if (budget.public_bytes != sum(len(x) for x in items.values()) or
            budget.archive_bytes != archive_size(map(len, items.values()))):
        raise ValueError('Unexpected deployment footprint')
    print('Site bytes', budget.public_bytes, 'archive', budget.archive_bytes, 'retained', len(entries_out))
    pairs = ft3_assets(items, index, store, datetime.now(timezone.utc))
    include_ft3(items, pairs, staged)
    next_id = digest(items['release.json'])
    output('more', more)
    if next_id == snapshot_id and not more:
        print('No additional verified times')
        return
    pack(work / 'artifact.tar', items)
    current_cache = staged / 'live'
    current_cache.mkdir()
    for name, raw in active.items():
        (current_cache / name).write_bytes(raw)
    output('snapshot', next_id)
    print('Published selection', (max(entries_out), min(entries_out)), 'active', run, 'more', more)


if __name__ == '__main__':
    command = sys.argv[1]
    work = Path(os.environ['RUNNER_TEMP']).resolve() / 'weather'
    if command == 'plan':
        plan(os.environ.get('FILL') == 'true')
    elif command == 'seed':
        seed_group(sys.argv[2], work / 'seed')
    elif command == 'build':
        work.mkdir(exist_ok=True)
        build(work)
    else:
        raise ValueError('Unknown operation')
