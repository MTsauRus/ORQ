"""Reject native-schema writers before historical logs/raw benchmarks change services."""
from pathlib import Path
import zipfile


def require_legacy_writer(jar):
    jar = Path(jar).resolve(strict=True)
    prefix = 'BOOT-INF/classes/ssafy/a508/logcollector/store/'
    with zipfile.ZipFile(jar) as archive:
        names = set(archive.namelist())
    if prefix + 'LogWriter.class' not in names:
        raise ValueError('expected a built Spring backend JAR')
    if prefix + 'LogBodyCodec.class' in names:
        raise ValueError('historical benchmark requires a pre-STO-403 logs/raw writer; use bench/store for native JSON')
    return jar


def require_legacy_compose(config):
    mounts = config['services']['backend']['volumes']
    jars = [m['source'] for m in mounts if isinstance(m, dict) and m.get('target') == '/app/app.jar']
    if len(jars) != 1:
        raise ValueError('historical benchmark requires one explicit backend JAR mount')
    return require_legacy_writer(jars[0])
