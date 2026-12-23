"""Suite tables (30 days): current schema, date partition, and partition variants for codecs / insert size."""
import re, sys
from ch import q
base = q("SHOW CREATE TABLE dbopt.v0 FORMAT TSVRaw").replace('CREATE TABLE dbopt.v0', 'CREATE TABLE @NAME@')
PART = "\nPARTITION BY extract(basename(source), '(\\d{8})_\\d{2}')\nORDER BY"
part = base.replace('\nORDER BY', PART, 1)
def codec(ddl, col, c):
    ddl, n = re.subn(r'(\n\s*`' + col + r'` [^\n]*?)CODEC\([^\n]*?\)\)?(,?\n)', lambda m: m.group(1) + f'CODEC({c})' + m.group(2), ddl)
    assert n == 1, col
    return ddl
z9 = codec(codec(part, 'data', 'ZSTD(9)'), 'search_text', 'ZSTD(9)')
z3 = re.sub(r'CODEC\(ZSTD\(1\)\)', 'CODEC(ZSTD(3))', part)
V = {'s0': base, 'sp': part, 'sp_z9': z9, 'sp_z3': z3, 'sp_b64': part}
q('CREATE DATABASE IF NOT EXISTS dbopt')
for k in (sys.argv[1:] or V):
    q(f'DROP TABLE IF EXISTS dbopt.{k} SYNC'); q(V[k].replace('@NAME@', f'dbopt.{k}')); print('created', k)
print(q("SELECT table, name, compression_codec FROM system.columns WHERE database='dbopt' AND table IN ('sp_z9','sp_z3') AND name IN ('data','search_text','source') ORDER BY table, name FORMAT TSV"))
