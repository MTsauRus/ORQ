"""Stage 2 (FINAL verify of stage-1 candidates) with and without the search_text text index, same candidates.
Stage 2 already narrows rows by the candidate identities (primary key), so the index may only add posting-list reads.
Checks the rows are identical and compares time / reads. 7-day window to the dense load end, first page (501 candidates).
Read only. Terms are picked from the data and never printed.
  python stage2_noindex.py [case ...]   (default: text_phrase text_common2 text_rare2)
"""
import json, sys, time
from datetime import timedelta
import ch
ch.URL = 'http://127.0.0.1:28123/'
import search as S
import suite_search as U
import pages as P
import cursor_bench as C


def verify(cond, start, cands, extra):
    tuples = ','.join(f"('{d}','{s}',{o})" for _, d, s, o in cands)
    where = (f"event_time >= '{P.ts(start)}' AND event_time < '{P.ts(P.END)}' AND {cond} "
             f"AND (device_id, source, `offset`) IN ({tuples})")
    qid, rows = S.run(f"SELECT {S.COLS} FROM {P.T} FINAL WHERE {where}{S.ORDER} LIMIT {len(cands)}", {**P.SETTINGS, **extra})
    return qid, rows


if __name__ == '__main__':
    cases = sys.argv[1:] or ['text_phrase', 'text_common2', 'text_rare2']
    p = U.pick(P.T)
    conds = None
    start = P.END - timedelta(days=7)
    for case in cases:
        cond = conds[case] if conds else {
            'text_phrase': f"search_text LIKE '%{U.esc(p['phrase'])}%'",
            'text_common2': f"search_text LIKE '%{U.esc(p['common2'])}%'",
            'text_rare2': f"search_text LIKE '%{U.esc(p['rare2'])}%'"}[case]
        log = {'s1': [], 's2': [], 'errors': 0}
        cands, _ = P.candidates(cond, start, None, P.LIMIT + 1, log)
        out = {'case': case, 'candidates': len(cands)}
        for label, extra in (('index', {}), ('no_index', {'ignore_data_skipping_indices': 'st_ng2'})):
            t0, qids, keys = time.time(), [], []
            for i in range(0, len(cands), P.BATCH):
                qid, rows = verify(cond, start, cands[i:i + P.BATCH], extra)
                qids.append(qid)
                keys += [(r['device_id'], r['source'], r['offset_value']) for r in (rows or [])]
            st = [S.stats([q]) for q in qids]
            out[label] = {'wall_s': round(time.time() - t0, 2), 'rows': len(keys),
                          'db_s': round(sum(x['ms_med'] for x in st) / 1000, 2),
                          'read_m': round(sum(x['read_rows'] for x in st) / 1e6, 1),
                          'errors': sorted({e for x in st for e in x['errors']}), 'hash': hash(tuple(keys)) & 0xffffffff}
        out['same_rows'] = out['index']['hash'] == out['no_index']['hash'] and out['index']['rows'] == out['no_index']['rows']
        print(json.dumps(out), flush=True)
