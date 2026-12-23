import urllib.request, urllib.parse, json, sys
URL='http://127.0.0.1:18123/'
def q(sql, fmt=None, settings=None):
    params={'user':'oht','password':'oht_local_dev'}
    if settings: params.update({k:str(v) for k,v in settings.items()})
    if fmt: sql=sql+' FORMAT '+fmt
    r=urllib.request.urlopen(urllib.request.Request(URL+'?'+urllib.parse.urlencode(params), data=sql.encode()), timeout=3600)
    return r.read().decode()
def rows(sql, settings=None):
    return [json.loads(l) for l in q(sql,'JSONEachRow',settings).splitlines() if l]
