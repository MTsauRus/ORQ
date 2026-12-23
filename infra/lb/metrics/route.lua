-- OPS-806 · nginx 접근 로그 JSON(infra/lb/nginx.conf 의 oht_lb) 한 줄을 지표 라벨로 줄인다.
-- 남기는 것: route · status · upstream_status(마지막 시도) · peer(마지막 upstream 의 host, OPS-817) · 소요 시간(초) · 바이트.
-- 나머지(URI · IP · request_id …)는 버린다.
-- request_time = client_time(앞단: 본문 수신 · 응답 전송) + upstream_time(LB→ingest). proxy_request_buffering on 이라 둘이 겹치지 않는다.
local function last_status(v)
  if type(v) ~= "string" or v == "" or v == "-" then return "none" end
  -- 재시도하면 "502, 200" 처럼 쉼표로 이어진다. 마지막 시도만 쓴다.
  local last = string.match(v, "([^,%s]+)%s*$")
  if last == nil or last == "-" then return "none" end
  return last
end

-- 재시도하면 "0.012, 0.034" 처럼 쉼표로 이어진다. 전부 더해 LB→ingest 에 쓴 시간으로 본다. upstream 에 안 갔으면 nil.
-- OPS-817 · 마지막 시도의 upstream 주소에서 host 만(포트 제거). "192.168.0.15:18080, 192.168.0.16:18080" → "192.168.0.16".
-- 값은 S 수만큼(2~3개)이라 라벨 카디널리티가 작다. upstream 에 안 갔으면 "none".
-- 환경변수 OHT_LB_PEER_NAMES("<host>=<이름> <host>=<이름>", 예 "192.168.0.15=S1 192.168.0.16=S2")가 있으면 host 를 그 이름으로 바꿔
-- 대시보드에 S1 · S2 로 보이게 한다(compose.lb.gen.yml 의 lb-metrics 가 genlb.env 값을 넘긴다). 없는 host 는 IP 그대로.
local peer_names = {}
do
  local spec = os.getenv("OHT_LB_PEER_NAMES")
  if type(spec) == "string" then
    for host, name in string.gmatch(spec, "([^=%s]+)=([^%s]+)") do peer_names[host] = name end
  end
end

local function last_peer(v)
  if type(v) ~= "string" or v == "" or v == "-" then return "none" end
  local last = string.match(v, "([^,%s]+)%s*$")
  if last == nil or last == "-" then return "none" end
  local host = string.match(last, "^(.*):%d+$")
  if host == nil then host = last end
  return peer_names[host] or host
end

local function upstream_seconds(v)
  if type(v) ~= "string" then return nil end
  local total, seen = 0, false
  for part in string.gmatch(v, "[^,:%s]+") do
    local n = tonumber(part)
    if n ~= nil then total, seen = total + n, true end
  end
  if seen then return total end
  return nil
end

function classify(tag, timestamp, record)
  local uri = record["uri"]
  local method = record["method"]
  local route
  if type(uri) ~= "string" then
    route = "unparsed"
  elseif uri == "/api/v1/logs" and method == "POST" then
    -- 발생기 preflight 의 빈 요청(400)은 버려지는 묶음이 없어 수집 경로에서 뺀다(bench/multi_agent/preflight.py).
    route = record["probe"] == "preflight" and "probe" or "ingest"
  elseif uri == "/healthz" then
    route = "health"
  elseif string.sub(uri, 1, 5) == "/api/" then
    route = "query"
  else
    route = "other"
  end
  local status = record["status"]
  local request_time = tonumber(record["request_time"]) or 0
  local upstream = upstream_seconds(record["upstream_response_time"])
  local client = request_time - (upstream or 0)
  if client < 0 then client = 0 end
  local out = {
    route = route,
    status = status ~= nil and string.format("%d", tonumber(status) or 0) or "none",
    upstream_status = last_status(record["upstream_status"]),
    peer = last_peer(record["upstream_addr"]),
    request_time = request_time,
    upstream_time = upstream or 0,
    has_upstream = upstream ~= nil and "1" or "0",
    client_time = client,
    request_bytes = tonumber(record["request_length"]) or 0,
    response_bytes = tonumber(record["bytes_sent"]) or 0,
  }
  return 2, timestamp, out
end
