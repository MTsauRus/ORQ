import re, sys
from ch import q

base = open(sys.argv[1], encoding='utf-8').read().replace('CREATE TABLE oht.logs_v2', 'CREATE TABLE @NAME@')
assert '@NAME@' in base


def drop_idx(ddl, names):
    for n in names:
        ddl, c = re.subn(r'\n\s*INDEX ' + n + r' [^\n]*', '', ddl)
        assert c == 1, n
    return re.sub(r',(\s*\n\))', r'\1', ddl)


PART = "\nPARTITION BY extract(basename(source), '(\\\\d{8})_\\\\d{2}')\nORDER BY"
V = {
    'v0': base,
    'v_part': base.replace('\nORDER BY', PART, 1),
    'v_noid': drop_idx(base, ['carrier_ng', 'port_ng']),
    'v_nost': drop_idx(base, ['st_ng2']),
    'v_proj': base.replace('\n)\nENGINE', ',\n    PROJECTION p_time (SELECT _part_offset ORDER BY event_time)\n)\nENGINE', 1)
                  .replace('SETTINGS ', "SETTINGS deduplicate_merge_projection_mode = 'rebuild', ", 1),
}
only = sys.argv[2:] or list(V)
q('CREATE DATABASE IF NOT EXISTS dbopt')
for k in only:
    q(f'DROP TABLE IF EXISTS dbopt.{k} SYNC')
    try:
        q(V[k].replace('@NAME@', f'dbopt.{k}'))
        print('created', k)
    except Exception as e:
        print('FAIL', k, getattr(e, 'read', lambda: b'')().decode()[:400])
