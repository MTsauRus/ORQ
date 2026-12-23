"""Late-stage Windows host telemetry via standard Win32 API, no dependencies."""
from pathlib import Path
import ctypes,json,time
from paths import OUT
class Memory(ctypes.Structure):
 _fields_=[('length',ctypes.c_ulong),('load',ctypes.c_ulong)]+[(n,ctypes.c_ulonglong) for n in ['total_phys','avail_phys','total_commit_limit','avail_commit','total_virtual','avail_virtual','avail_extended']]
class FileTime(ctypes.Structure):
 _fields_=[('low',ctypes.c_ulong),('high',ctypes.c_ulong)]
 def value(self):return self.low+(self.high<<32)
def cpu_times():
 a,b,c=FileTime(),FileTime(),FileTime();ctypes.windll.kernel32.GetSystemTimes(ctypes.byref(a),ctypes.byref(b),ctypes.byref(c));return a.value(),b.value()+c.value()
def main():
 previous=cpu_times()
 while not (OUT/'stop-observer').exists():
  m=Memory();m.length=ctypes.sizeof(m)
  assert ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m))
  now=cpu_times();delta=now[1]-previous[1];cpu=100*(1-(now[0]-previous[0])/delta) if delta else None;previous=now
  try:phase=json.loads((OUT/'phase.json').read_text())['phase']
  except Exception:phase='unknown'
  row={'at':time.time(),'phase':phase,'host_cpu_percent':cpu,**{name:getattr(m,name) for name,_ in Memory._fields_}}
  with (OUT/'host-windows.jsonl').open('a',encoding='utf-8') as f:f.write(json.dumps(row)+'\n')
  time.sleep(3)
if __name__=='__main__':main()
