// 로그 행 타입. 아래 DataByType 의 이벤트와 필드는 지어낸 샘플이다. 실제 스키마는 저장소에 두지 않는다(data/README.md).
export type Int = number;

export type Float = number;

export type LogLevel = 'DEBUG' | 'INFO' | 'WARN' | 'ERROR' | 'FATAL';

export type LogGroup = 'SEQ' | 'TRF' | 'MOT' | 'POS' | 'SAF' | 'ALM' | 'HTH' | 'COM' | 'MGT' | 'DEV';

export type LoggerName = 'MAIN_A' | 'MAIN_B' | 'MAIN_C' | 'MAIN_D' | 'SIDEA' | 'SIDEB' | 'SIDEC' | 'SIDED' | 'SIDEE';

export interface CommonLogFields {
  device_id: string;
  source: string;
  event_time: string;
  collected_at: string;
  offset: Int;
  raw: string;
}

export type LogType = keyof DataByType;

export type GroupOf<T extends LogType> = T extends `${infer G extends LogGroup}/${string}` ? G : never;

export interface SearchColumns {
  logger: LoggerName;
  level: LogLevel;
  method: string;
  result: string | null;
  is_error: 0 | 1;
  err_text: string | null;
  reason: string | null;
  carrier_id: string | null;
  port_id: string | null;
  node: Int | null;
  alarm_code: Int | null;
  alarm_name: string | null;
  search_text: string;
}

export type LogRow = {
  [T in LogType]: CommonLogFields & SearchColumns & { grp: GroupOf<T>; type: T; data: DataByType[T] };
}[LogType];

export interface IdMatch {
  value: string;
  match: 'exact' | 'prefix';
}

export interface DataCondition {
  path: string;
  op: '=' | '!=' | '>' | '>=' | '<' | '<=';
  value: string | number | boolean;
}

export interface SearchCursor {
  event_time: string;
  device_id: string;
  source: string;
  offset: Int;
}

interface SearchBase {
  from: string;
  to: string;
  device_ids?: string[];
  loggers?: LoggerName[];
  levels?: LogLevel[];
  groups?: LogGroup[];
  types?: LogType[];
  method?: string;
  only_errors?: boolean;
  text?: string;
  message?: string;
  carrier_id?: IdMatch;
  port_id?: IdMatch;
  node?: Int;
  alarm_code?: Int;
  data?: DataCondition[];
  limit: Int;
  cursor?: SearchCursor;
}

export type LogSearchRequest = SearchBase;

export interface LogSearchResponse {
  rows: LogRow[];
  next_cursor: SearchCursor | null;
}

export interface TrendPoint {
  bucket: string;
  device_id?: string;
  type?: LogType;
  level?: LogLevel;
  rows: Int;
  errors: Int;
}

export interface DataByType {
  'SEQ/PHASE_SHIFT': {
    seq?: string[];
    from?: string;
    to: string;
  };
  'SEQ/LOCATE': {
    phase: string;
    node?: Int;
    result?: string;
  };
  'SEQ/MOVE_JOB': {
    phase: string;
    tag_span?: [Int, Int];
    seq?: string[];
  };
  'SEQ/PUT_JOB': {
    phase: string;
    spent_ms?: Int;
    result?: string;
  };
  'SEQ/TAKE_JOB': {
    phase: string;
    result?: string;
  };
  'TRF/LIFT_ORDER': {
    kind: string;
    port_id?: string;
    node?: Int;
    lift_goal?: Float;
    shift_goal?: Float;
  };
  'TRF/LIFT_SAMPLE': {
    tag?: string;
    lift_pos: Float;
    shift_pos: Float;
  };
  'TRF/CLAW': {
    item: string;
    from: string | boolean;
    to: string | boolean;
  };
  'TRF/TAG_SCAN': {
    result: string;
    carrier_id?: string;
  };
  'MOT/MOVE_ORDER': {
    src_point: Int;
    dst_point: Int;
    halt_point?: Int;
    result?: string;
  };
  'MOT/ROUTE_PLAN': {
    src_point?: Int;
    dst_point?: Int;
    path: Int[];
  };
  'MOT/GATE_CHECK': {
    gate: string;
    edge_id: Int;
    src_point?: Int;
    dst_point?: Int;
    node?: Int;
    by?: string;
    holder?: string;
    zcu?: string;
    held_ms?: Float;
  };
  'MOT/REACHED': {
    node: Int;
  };
  'MOT/HALT': {
    phase: string;
    node?: Int;
  };
  'MOT/RUN_SAMPLE': {
    seq?: string[];
    latch?: boolean;
  };
  'MOT/NUDGE': {
    axis: string;
    kind: string;
    target: Float | null;
    result?: string;
  };
  'MOT/MOTOR_POWER': {
    axis: string;
    state: string;
  };
  'MOT/CLAMP': {
    axis: string;
    state: string;
  };
  'MOT/AXIS_HALT': {
    axis: string;
  };
  'MOT/TUNE': {
    axis: string;
    target?: string;
    result?: string;
  };
  'POS/TAG_READ': {
    target?: string;
    action?: string;
  };
  'POS/TAG_ADJUST': {
    result: string;
    leftover?: Float;
  };
  'POS/OFFSET_CALC': {
    aim_shift?: Float;
  };
  'POS/COORD': {
    now_pos?: Float;
  };
  'SAF/PROXIMITY': {
    from?: string;
    to?: string;
  };
  'SAF/BUMP': {
    state: string;
  };
  'ALM/ALARM': {
    state: string;
    code: Int;
    name?: string;
  };
  'ALM/DRIVER_FAULT': {
    state: string;
    axis?: string;
    code?: Int;
  };
  'HTH/VITALS': {
    core_heat?: Float;
    radio_db?: Int;
  };
  'COM/UNIT_REPORT': {
    state?: string;
    at_point?: Int;
    ahead_point?: Int;
    goal_point?: Int;
    gap_mm?: Float;
    vel?: Float;
  };
  'COM/HOST_ORDER': {
    cmd: string;
  };
  'COM/LINK_STATE': {
    state: Int;
    signal_db?: Int;
  };
  'COM/LINK_METRIC': {
    impaired: boolean;
  };
  'MGT/APP_LIFE': {
    phase: string;
  };
  'MGT/BUILD_INFO': {
    build_tag: string;
  };
  'DEV/LOOP_STATS': {
    spent_ms: Int;
  };
  'DEV/CALL': {
    api: string;
    result?: string;
  };
}
