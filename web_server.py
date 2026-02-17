import os
import sys
import json
import asyncio
import threading
import shutil
import time
from datetime import date, datetime, timedelta
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, BackgroundTasks
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
import uvicorn

# 将当前目录加入路径
current_dir = os.path.dirname(os.path.abspath(__file__))
sys.path.append(current_dir)

import read_save1
import dify_agent_batch
import match_workflow

# 创建统一数据目录
WEB_DATA_DIR = os.path.join(current_dir, "web_data")
os.makedirs(WEB_DATA_DIR, exist_ok=True)

# 数据库配置路径
DB_CONFIG_PATH = os.path.join(current_dir, "db_config.json")
DEFAULT_DB_DSN = "postgresql://postgres:cfzs123@192.168.1.188:5432/postgres"

def get_db_config():
    default_config = {
        "mode": "single",
        "dsn": DEFAULT_DB_DSN,
        "selected_dsns": [],
        "history": []
    }
    if os.path.exists(DB_CONFIG_PATH):
        try:
            with open(DB_CONFIG_PATH, "r", encoding="utf-8") as f:
                config = json.load(f)
                # 补全缺失字段
                for k, v in default_config.items():
                    if k not in config: config[k] = v
                return config
        except: pass
    return default_config

def save_db_config(config):
    with open(DB_CONFIG_PATH, "w", encoding="utf-8") as f:
        json.dump(config, f, ensure_ascii=False, indent=2)

REALTIME_CONFIG_PATH = os.path.join(current_dir, "realtime_config.json")
REALTIME_DIR = os.path.join(WEB_DATA_DIR, "realtime")
REALTIME_STATE_PATH = os.path.join(REALTIME_DIR, "state.json")
REALTIME_SNAPSHOT_PATH = os.path.join(REALTIME_DIR, "snapshot.json")
REALTIME_JSONL_PATH = os.path.join(REALTIME_DIR, "rt_messages.jsonl")
os.makedirs(REALTIME_DIR, exist_ok=True)

def get_realtime_config():
    default_config = {
        "enabled": False,
        "span_days": 1,
        "refresh_interval_sec": 60,
        "mode": "single",
        "dsn": DEFAULT_DB_DSN,
        "selected_dsns": [],
        "history": []
    }
    if os.path.exists(REALTIME_CONFIG_PATH):
        try:
            with open(REALTIME_CONFIG_PATH, "r", encoding="utf-8") as f:
                config = json.load(f)
                for k, v in default_config.items():
                    if k not in config: config[k] = v
                # 实时数据库历史与主数据库配置历史保持一致
                config["history"] = list(get_db_config().get("history", []))
                return config
        except: pass
    default_config["history"] = list(get_db_config().get("history", []))
    return default_config

def save_realtime_config(config):
    with open(REALTIME_CONFIG_PATH, "w", encoding="utf-8") as f:
        json.dump(config, f, ensure_ascii=False, indent=2)

def _normalize_seen(state: dict) -> dict:
    seen = state.get("seen", {}) or {}
    normalized = {}
    for k, v in seen.items():
        if isinstance(v, set):
            normalized[k] = v
        elif isinstance(v, list):
            normalized[k] = set(v)
        else:
            normalized[k] = set()
    state["seen"] = normalized
    seen_map = state.get("seen_map", {}) or {}
    if isinstance(seen_map, dict):
        state["seen_map"] = {str(k): str(v) for k, v in seen_map.items()}
    else:
        state["seen_map"] = {}
    return state

def load_realtime_state() -> dict:
    default_state = {
        "last_fetch_at": None,
        "last_update_at": None,
        "window_start": None,
        "window_end": None,
        "seen": {},
        "seen_map": {},
        "pending_count": 0,
        "pending_sell": 0,
        "pending_buy": 0,
        "config_signature": None
    }
    if os.path.exists(REALTIME_STATE_PATH):
        try:
            with open(REALTIME_STATE_PATH, "r", encoding="utf-8") as f:
                state = json.load(f)
                for k, v in default_state.items():
                    if k not in state: state[k] = v
                return _normalize_seen(state)
        except: pass
    return _normalize_seen(default_state)

def save_realtime_state(state: dict):
    state = _normalize_seen(state)
    out_state = dict(state)
    seen_out = {}
    for k, v in out_state.get("seen", {}).items():
        seen_out[k] = sorted(list(v)) if isinstance(v, set) else v
    out_state["seen"] = seen_out
    with open(REALTIME_STATE_PATH, "w", encoding="utf-8") as f:
        json.dump(out_state, f, ensure_ascii=False, indent=2)

app = FastAPI(title="MatchMaster Console")

# 全局状态管理
class TaskStatus:
    def __init__(self):
        self.is_running = False
        self.logs = []
        self.progress = {"phase": "idle", "percent": 0, "completed": 0, "total": 0, "eta": "--"}
        self.connections = set()
        self.lock = threading.Lock()
        self.current_task_meta = None

    async def broadcast(self, data: dict):
        with self.lock:
            if not self.connections: 
                return
            connections_copy = list(self.connections)
        
        disconnected = set()
        for conn in connections_copy:
            try:
                await conn.send_json(data)
            except Exception as e:
                print(f"WebSocket send error: {e}")
                disconnected.add(conn)
        
        with self.lock:
            self.connections -= disconnected

    async def add_log(self, message: str, level: str = "info"):
        timestamp = datetime.now().strftime("%H:%M:%S")
        log_entry = {"time": timestamp, "msg": message, "level": level}
        with self.lock:
            self.logs.append(log_entry)
            if len(self.logs) > 100: self.logs.pop(0)
        print(f"[{level.upper()}] {message}")
        await self.broadcast({"type": "log", "data": log_entry})

    async def update_progress(self, phase: str, percent: float, completed: int = 0, total: int = 0, eta: str = "--"):
        self.progress = {"phase": phase, "percent": percent, "completed": completed, "total": total, "eta": eta}
        await self.broadcast({"type": "progress", "data": self.progress})

    async def update_stats(self, stats: dict):
        await self.broadcast({"type": "stats", "data": stats})

status = TaskStatus()

realtime_lock = threading.Lock()
realtime_state = load_realtime_state()
realtime_thread = None
realtime_stop_event = threading.Event()

@app.on_event("startup")
async def on_startup():
    start_realtime_thread(asyncio.get_running_loop())

@app.on_event("shutdown")
async def on_shutdown():
    stop_realtime_thread()

def get_task_dir(num: str) -> str:
    """获取任务数据目录"""
    task_dir = os.path.join(WEB_DATA_DIR, f"task_{num}")
    os.makedirs(task_dir, exist_ok=True)
    return task_dir

def get_meta_path(num: str) -> str:
    """获取元数据文件路径"""
    return os.path.join(get_task_dir(num), "meta.json")

def load_task_meta(num: str) -> dict:
    """加载任务元数据"""
    meta_path = get_meta_path(num)
    if os.path.exists(meta_path):
        try:
            with open(meta_path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as e:
            print(f"Error loading meta for task {num}: {e}")
            return None
    return None

def save_task_meta(num: str, meta: dict):
    """保存任务元数据"""
    meta_path = get_meta_path(num)
    with open(meta_path, "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)

def get_db_path(num: str) -> str:
    """获取向量库路径（在web_data下）"""
    return os.path.join(get_task_dir(num), "chroma_db")

def get_jsonl_path(num: str) -> str:
    """获取原始数据文件路径"""
    return os.path.join(get_task_dir(num), f"messages{num}.jsonl")

def get_buy_sell_paths(num: str) -> tuple:
    """获取买卖分类文件路径"""
    task_dir = get_task_dir(num)
    return (
        os.path.join(task_dir, f"messages{num}_buy.json"),
        os.path.join(task_dir, f"messages{num}_sell.json")
    )

def get_result_path(num: str) -> str:
    """获取最终结果文件路径"""
    return os.path.join(get_task_dir(num), f"final_matched_{num}.json")

# --- Realtime helpers ---

def _get_realtime_dsns(config: dict) -> list:
    mode = config.get("mode", "single")
    if mode == "multi":
        dsns = config.get("selected_dsns", []) or []
        if not dsns:
            dsns = [config.get("dsn", DEFAULT_DB_DSN)]
    else:
        dsns = [config.get("dsn", DEFAULT_DB_DSN)]
    return dsns

def _realtime_signature(config: dict) -> str:
    key = {
        "mode": config.get("mode", "single"),
        "dsn": config.get("dsn", DEFAULT_DB_DSN),
        "selected_dsns": config.get("selected_dsns", []) or []
    }
    return json.dumps(key, sort_keys=True, ensure_ascii=False)

def _get_window_dates(span_days: int) -> tuple:
    end_d = date.today()
    span = max(1, int(span_days or 1))
    start_d = end_d - timedelta(days=span - 1)
    return start_d, end_d

def _parse_ts_value(value, ts_mode: str):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    try:
        if ts_mode == "epoch_ms":
            return datetime.fromtimestamp(int(value) / 1000.0)
        if ts_mode == "epoch_s":
            return datetime.fromtimestamp(int(value))
    except Exception:
        pass
    s = str(value).strip()
    if not s:
        return None
    try:
        return datetime.fromisoformat(s)
    except Exception:
        pass
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(s[:len(fmt)], fmt)
        except Exception:
            continue
    if len(s) >= 10:
        try:
            return datetime.strptime(s[:10], "%Y-%m-%d")
        except Exception:
            pass
    return None

def _offer_in_window(offer: dict, window_start_str: str) -> bool:
    date_max = offer.get("_source_date_max")
    if date_max:
        return str(date_max) >= window_start_str
    dates = offer.get("_source_dates") or []
    if dates:
        return max([str(d) for d in dates]) >= window_start_str
    return True

def _offer_key(product_name: str, offer: dict) -> str:
    key_obj = {
        "p": product_name,
        "s": offer.get("supplier"),
        "price": offer.get("price"),
        "amount": offer.get("amount"),
        "date": offer.get("_source_date_max"),
        "idx": offer.get("_source_indices")
    }
    return json.dumps(key_obj, sort_keys=True, ensure_ascii=False)

def _merge_snapshot(existing: list, incoming: list) -> list:
    merged = {}
    seen_keys = set()

    def add_items(items: list):
        for item in items or []:
            p_name = item.get("product_name")
            if not p_name: continue
            if p_name not in merged:
                merged[p_name] = []
            for offer in item.get("offers", []) or []:
                key = _offer_key(p_name, offer)
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                merged[p_name].append(offer)

    add_items(existing)
    add_items(incoming)

    return [{"product_name": p, "offers": offers} for p, offers in merged.items()]

def _offer_date(offer: dict):
    date_max = offer.get("_source_date_max")
    if date_max:
        return str(date_max)
    dates = offer.get("_source_dates") or []
    if dates:
        return max([str(d) for d in dates])
    return None

def _filter_snapshot_by_window(data: list, start_d: date, end_d: date) -> list:
    start_s = start_d.isoformat()
    end_s = end_d.isoformat()
    filtered = []
    for item in data or []:
        p_name = item.get("product_name")
        if not p_name:
            continue
        offers = []
        seen_keys = set()
        for offer in item.get("offers", []) or []:
            offer_d = _offer_date(offer)
            if offer_d and (offer_d < start_s or offer_d > end_s):
                continue
            k = _offer_key(p_name, offer)
            if k in seen_keys:
                continue
            seen_keys.add(k)
            offers.append(offer)
        if offers:
            filtered.append({"product_name": p_name, "offers": offers})
    return filtered

def _count_offers(data: list) -> int:
    return sum(len(item.get("offers", []) or []) for item in data or [])

def _load_realtime_snapshot() -> dict:
    if os.path.exists(REALTIME_SNAPSHOT_PATH):
        try:
            with open(REALTIME_SNAPSHOT_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}
    return {}

def _save_realtime_snapshot(snapshot: dict):
    with open(REALTIME_SNAPSHOT_PATH, "w", encoding="utf-8") as f:
        json.dump(snapshot, f, ensure_ascii=False, indent=2)

def _write_realtime_jsonl(messages_by_sender: dict):
    with open(REALTIME_JSONL_PATH, "w", encoding="utf-8") as f:
        for sid, msgs in messages_by_sender.items():
            if not msgs:
                continue
            out_obj = {
                "source": "realtime",
                "sender_id": sid,
                "message_content": msgs,
                "count": len(msgs)
            }
            f.write(json.dumps(out_obj, ensure_ascii=False) + "\n")

def _collect_realtime_messages(config: dict, state: dict) -> tuple:
    dsns = _get_realtime_dsns(config)
    span_days = int(config.get("span_days", 1) or 1)
    start_d, end_d = _get_window_dates(span_days)
    window_start_str = start_d.isoformat()
    window_end_str = end_d.isoformat()

    seen = state.get("seen", {}) or {}
    keep_days = max(30, span_days + 3)
    keep_start = (date.today() - timedelta(days=keep_days - 1)).isoformat()
    for d in list(seen.keys()):
        if str(d) < keep_start:
            seen.pop(d, None)

    new_messages = {}
    new_count = 0

    tables_to_query = [("group_chat_records", "sender_id"), ("user_chat_records", "user_id")]
    schema = getattr(read_save1, "DEFAULT_PG_SCHEMA", "public")

    from psycopg2 import sql

    for current_dsn in dsns:
        try:
            with read_save1._safe_connect(current_dsn) as con:
                cur = con.cursor()
                ts_mode, _ = read_save1._detect_timestamp_mode(cur, schema, tables_to_query[0][0])

                timestamp_col = sql.Identifier("timestamp")
                if ts_mode in {"text", "timestamp"}:
                    if start_d == end_d:
                        ts_condition = sql.SQL("substr({ts}::text, 1, 10) = %s").format(ts=timestamp_col)
                        ts_params = [start_d.isoformat()]
                    else:
                        ts_condition = sql.SQL("substr({ts}::text, 1, 10) BETWEEN %s AND %s").format(ts=timestamp_col)
                        ts_params = [start_d.isoformat(), end_d.isoformat()]
                else:
                    start_dt = datetime.combine(start_d, datetime.min.time())
                    end_dt = datetime.combine(end_d, datetime.max.time())
                    s_val = int(start_dt.timestamp()) * (1000 if ts_mode == "epoch_ms" else 1)
                    e_val = int(end_dt.timestamp()) * (1000 if ts_mode == "epoch_ms" else 1)
                    ts_condition = sql.SQL("{ts} BETWEEN %s AND %s").format(ts=timestamp_col)
                    ts_params = [s_val, e_val]

                for table_body, id_col in tables_to_query:
                    cur.execute(sql.SQL("SELECT source, {id}, message_content, {ts} FROM {t} WHERE {c}").format(
                        id=sql.Identifier(id_col),
                        ts=timestamp_col,
                        t=sql.Identifier(schema, table_body),
                        c=ts_condition
                    ), tuple(ts_params))

                    for source, ident, content, ts_val in cur:
                        if not ident:
                            continue
                        sid = str(ident).strip()
                        if sid.lower() in {"self", "system"} or read_save1._is_blocked_sender(sid):
                            continue
                        msg = str(content).strip() if content else ""
                        if not msg:
                            continue

                        msg_dt = _parse_ts_value(ts_val, ts_mode)
                        date_str = None
                        if msg_dt:
                            date_str = msg_dt.date().isoformat()
                        else:
                            s = str(ts_val).strip()
                            if len(s) >= 10:
                                date_str = s[:10]
                        if not date_str:
                            continue
                        if date_str < window_start_str or date_str > window_end_str:
                            continue

                        key = f"{sid}||{msg}"
                        if date_str not in seen:
                            seen[date_str] = set()
                        if key in seen[date_str]:
                            continue
                        seen[date_str].add(key)

                        if sid not in new_messages:
                            new_messages[sid] = []
                        new_messages[sid].append({"text": msg, "date": date_str})
                        new_count += 1
        except Exception as e:
            print(f"[Realtime] Error processing {current_dsn}: {e}")
            continue

    state["seen"] = seen
    state["window_start"] = window_start_str
    state["window_end"] = window_end_str
    state["last_fetch_at"] = datetime.now().isoformat()

    return new_messages, new_count, state

# --- 流水线包装函数 ---

def sync_pipeline_runner(num, mode, start_d, end_d, threads, embed_threads, top_k, limit, main_loop):
    # 移除本地 loop 创建，直接使用传入的 main_loop
    # loop = asyncio.new_event_loop()
    # asyncio.set_event_loop(loop)
    
    task_dir = get_task_dir(num)
    db_path = get_db_path(num)
    jsonl_path = get_jsonl_path(num)
    
    # 获取当前数据库配置
    db_config = get_db_config()
    db_mode = db_config.get("mode", "single")
    if db_mode == "multi":
        db_dsns = db_config.get("selected_dsns", [])
        # 如果没选，兜底使用当前默认
        if not db_dsns: db_dsns = [db_config.get("dsn", DEFAULT_DB_DSN)]
    else:
        db_dsns = [db_config.get("dsn", DEFAULT_DB_DSN)]

    # 创建元数据
    meta = {
        "num": num,
        "status": "running",
        "created_at": datetime.now().isoformat(),
        "params": {
            "mode": mode,
            "start_date": start_d.isoformat(),
            "end_date": end_d.isoformat(),
            "threads": threads,
            "embed_threads": embed_threads,
            "top_k": top_k,
            "limit": limit,
            "db_dsn": db_dsns[0] if db_dsns else DEFAULT_DB_DSN, # 保持兼容性
            "db_dsns": db_dsns,
            "db_mode": db_mode
        },
        "stats": {
            "exported_records": 0,
            "embedded_offers": 0,
            "matched_demands": 0,
            "matched_pairs": 0
        },
        "phases": {}
    }
    status.current_task_meta = meta
    
    # 用于跟踪当前阶段名称
    current_phase_label = "processing"

    def log_cb(msg, level="info"):
        try:
            future = asyncio.run_coroutine_threadsafe(status.add_log(msg, level), main_loop)
            # future.result(timeout=2) # 不强制等待结果，避免阻塞
        except Exception as e:
            print(f"[LOG ERROR] {e}")

    def prog_cb(data):
        nonlocal current_phase_label
        try:
            # 优先使用 data 中带过来的 phase 名称
            phase_name = data.get("phase", current_phase_label)
            future = asyncio.run_coroutine_threadsafe(
                status.update_progress(
                    phase=phase_name, 
                    percent=data.get("percent", 0),
                    completed=data.get("completed", 0),
                    total=data.get("total", 0),
                    eta=data.get("eta", "--")
                ), main_loop)
            # future.result(timeout=2)
        except Exception as e:
            print(f"[PROGRESS ERROR] {e}")

    def stats_cb(stats_update: dict):
        """更新统计数据"""
        meta["stats"].update(stats_update)
        try:
            future = asyncio.run_coroutine_threadsafe(status.update_stats(meta["stats"]), main_loop)
            # future.result(timeout=2)
        except Exception as e:
            print(f"[STATS ERROR] {e}")

    try:
        # 步骤1: 获取数据
        current_phase_label = "步骤1: 获取数据"
        asyncio.run_coroutine_threadsafe(status.update_progress(current_phase_label, 0), main_loop)
        log_cb(f"🚀 开始执行 {current_phase_label} (编号 {num})...")
        log_cb(f"📁 数据目录: {task_dir}")
        
        read_save1.export_messages(
            db_dsn=db_dsns, # 传递列表
            output_path=jsonl_path, 
            mode=mode, 
            start_date_obj=start_d, 
            end_date_obj=end_d, 
            log_callback=log_cb
        )
        
        # 统计导出记录数
        exported_count = 0
        if os.path.exists(jsonl_path):
            with open(jsonl_path, 'r', encoding='utf-8') as f:
                exported_count = sum(1 for _ in f)
        meta["stats"]["exported_records"] = exported_count
        meta["phases"]["phase1"] = {"status": "completed", "exported": exported_count}
        log_cb(f"✅ {current_phase_label} 完成: 导出 {exported_count} 条原始记录", "success")
        
        # 步骤2: 信息提取
        current_phase_label = "步骤2: 信息提取"
        asyncio.run_coroutine_threadsafe(status.update_progress(current_phase_label, 0), main_loop)
        log_cb(f"🚀 开始执行 {current_phase_label}...")
        if limit:
            log_cb(f"⚠️ 测试模式: 仅处理前 {limit} 条记录")
        
        from main_pipeline import DIFY_PHASE2_API_KEY, DIFY_BASE_URL
        buy_file, sell_file = dify_agent_batch.run_batch_analysis(
            input_file=jsonl_path, 
            api_key=DIFY_PHASE2_API_KEY, 
            base_url=DIFY_BASE_URL, 
            threads=threads, 
            limit=limit,
            log_callback=log_cb, 
            progress_callback=prog_cb,
            phase_name=current_phase_label
        )
        
        # 统计分类结果
        buy_count, sell_count = 0, 0
        if buy_file and os.path.exists(buy_file):
            with open(buy_file, 'r', encoding='utf-8') as f:
                buy_data = json.load(f)
                buy_count = sum(len(item.get("offers", [])) for item in buy_data)
        if sell_file and os.path.exists(sell_file):
            with open(sell_file, 'r', encoding='utf-8') as f:
                sell_data = json.load(f)
                sell_count = sum(len(item.get("offers", [])) for item in sell_data)
        
        meta["stats"]["buy_offers"] = buy_count
        meta["stats"]["sell_offers"] = sell_count
        meta["phases"]["phase2"] = {"status": "completed", "buy": buy_count, "sell": sell_count}
        log_cb(f"✅ 步骤2 完成: 分类为 {buy_count} 条需求 / {sell_count} 条供应", "success")
        
        # 步骤3 & 4 由 match_workflow 处理
        from main_pipeline import ALIYUN_API_KEY, DIFY_PHASE3_API_KEY
        result_file = match_workflow.run_match_workflow(
            num=num, 
            threads=threads, 
            embed_threads=embed_threads,
            aliyun_key=ALIYUN_API_KEY, 
            dify_key=DIFY_PHASE3_API_KEY, 

            db_path=db_path,
            top_k=top_k, 
            log_callback=log_cb, 
            progress_callback=prog_cb
        )
        
        # 统计匹配结果
        if result_file and os.path.exists(result_file):
            with open(result_file, 'r', encoding='utf-8') as f:
                results = json.load(f)
                matched_demands = len(results)
                matched_pairs = sum(len(r.get("matched_offers", [])) for r in results)
            meta["stats"]["matched_demands"] = matched_demands
            meta["stats"]["matched_pairs"] = matched_pairs
            meta["phases"]["phase3"] = {"status": "completed", "demands": matched_demands, "pairs": matched_pairs}
            
            # 移动文件到web_data目录
            task_buy, task_sell = get_buy_sell_paths(num)
            if buy_file and os.path.exists(buy_file):
                shutil.move(buy_file, task_buy)
            if sell_file and os.path.exists(sell_file):
                shutil.move(sell_file, task_sell)

            # 移动结果文件到web_data目录
            task_result = get_result_path(num)
            shutil.move(result_file, task_result)
            log_cb(f"✅ Phase 3 完成: {matched_demands} 组需求匹配到 {matched_pairs} 对组合", "success")
        
        meta["status"] = "completed"
        meta["completed_at"] = datetime.now().isoformat()
        save_task_meta(num, meta)
        
        log_cb(f"🎉 流水线任务 {num} 全部执行完成！", "success")
        log_cb(f"📊 汇总: 导出{exported_count}条 → 分类{buy_count}买/{sell_count}卖 → 匹配{matched_demands}组", "success")
        asyncio.run_coroutine_threadsafe(status.update_progress("finished", 100), main_loop)
        
    except Exception as e:
        meta["status"] = "error"
        meta["error"] = str(e)
        save_task_meta(num, meta)
        log_cb(f"❌ 运行报错: {str(e)}", "error")
        import traceback
        log_cb(traceback.format_exc(), "error")
    finally:
        status.is_running = False
        status.current_task_meta = None

def _get_realtime_state_payload() -> dict:
    cfg = get_realtime_config()
    with realtime_lock:
        state = dict(realtime_state)
    state.pop("seen", None)
    state["enabled"] = bool(cfg.get("enabled", False))
    state["span_days"] = int(cfg.get("span_days", 1) or 1)
    state["refresh_interval_sec"] = int(cfg.get("refresh_interval_sec", 60) or 60)
    return state

def _update_realtime_snapshot_from_files(buy_file: str | None, sell_file: str | None, window_start: date, window_end: date, config: dict, updated_at: str):
    snapshot = _load_realtime_snapshot()
    existing_sell = snapshot.get("sell_data", [])
    existing_buy = snapshot.get("buy_data", [])
    incoming_sell = []
    incoming_buy = []

    if sell_file and os.path.exists(sell_file):
        try:
            with open(sell_file, "r", encoding="utf-8") as f:
                incoming_sell = json.load(f)
        except Exception:
            incoming_sell = []
    if buy_file and os.path.exists(buy_file):
        try:
            with open(buy_file, "r", encoding="utf-8") as f:
                incoming_buy = json.load(f)
        except Exception:
            incoming_buy = []

    merged_sell = _merge_snapshot(existing_sell, incoming_sell)
    merged_buy = _merge_snapshot(existing_buy, incoming_buy)

    meta = {
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
        "span_days": int(config.get("span_days", 1) or 1),
        "updated_at": updated_at,
        "sell_count": _count_offers(merged_sell),
        "buy_count": _count_offers(merged_buy)
    }
    new_snapshot = {"meta": meta, "sell_data": merged_sell, "buy_data": merged_buy}
    _save_realtime_snapshot(new_snapshot)
    return meta

def _run_realtime_cycle(main_loop):
    global realtime_state
    cfg = get_realtime_config()
    if not cfg.get("enabled"):
        return

    signature = _realtime_signature(cfg)
    start_d, end_d = _get_window_dates(int(cfg.get("span_days", 1) or 1))

    with realtime_lock:
        state = dict(realtime_state)
        if state.get("config_signature") != signature:
            state = load_realtime_state()
            state["seen"] = {}
            state["seen_map"] = {}
            state["pending_count"] = 0
            state["pending_sell"] = 0
            state["pending_buy"] = 0
            state["last_fetch_at"] = None
            state["last_update_at"] = None
            state["config_signature"] = signature
            try:
                if os.path.exists(REALTIME_SNAPSHOT_PATH):
                    os.remove(REALTIME_SNAPSHOT_PATH)
            except Exception:
                pass

    new_messages, new_count, state = _collect_realtime_messages(cfg, state)
    updated_at = datetime.now().isoformat()

    buy_file = None
    sell_file = None
    new_buy_count = 0
    new_sell_count = 0

    if new_count > 0:
        _write_realtime_jsonl(new_messages)
        try:
            from main_pipeline import DIFY_PHASE2_API_KEY, DIFY_BASE_URL
            buy_file, sell_file = dify_agent_batch.run_batch_analysis(
                input_file=REALTIME_JSONL_PATH,
                api_key=DIFY_PHASE2_API_KEY,
                base_url=DIFY_BASE_URL,
                threads=5,
                limit=None
            )
        except Exception as e:
            print(f"[Realtime] Dify analysis error: {e}")

        if buy_file and os.path.exists(buy_file):
            try:
                with open(buy_file, "r", encoding="utf-8") as f:
                    buy_data = json.load(f)
                new_buy_count = _count_offers(buy_data)
            except Exception:
                new_buy_count = 0
        if sell_file and os.path.exists(sell_file):
            try:
                with open(sell_file, "r", encoding="utf-8") as f:
                    sell_data = json.load(f)
                new_sell_count = _count_offers(sell_data)
            except Exception:
                new_sell_count = 0

    _update_realtime_snapshot_from_files(buy_file, sell_file, start_d, end_d, cfg, updated_at)

    if new_count > 0:
        state["pending_count"] = int(state.get("pending_count", 0) or 0) + new_count
        state["pending_sell"] = int(state.get("pending_sell", 0) or 0) + new_sell_count
        state["pending_buy"] = int(state.get("pending_buy", 0) or 0) + new_buy_count
    if new_count > 0:
        state["last_update_at"] = updated_at

    with realtime_lock:
        realtime_state = state
        save_realtime_state(realtime_state)

    if new_count > 0:
        try:
            asyncio.run_coroutine_threadsafe(
                status.broadcast({
                    "type": "realtime_update",
                    "data": {
                        "count": state.get("pending_count", 0),
                        "sell_count": state.get("pending_sell", 0),
                        "buy_count": state.get("pending_buy", 0),
                        "increment_count": new_count,
                        "increment_sell": new_sell_count,
                        "increment_buy": new_buy_count,
                        "updated_at": updated_at,
                        "window_start": start_d.isoformat(),
                        "window_end": end_d.isoformat()
                    }
                }),
                main_loop
            )
        except Exception as e:
            print(f"[Realtime] WS broadcast error: {e}")

def realtime_loop(main_loop):
    while not realtime_stop_event.is_set():
        cfg = get_realtime_config()
        if not cfg.get("enabled"):
            realtime_stop_event.wait(1)
            continue
        try:
            _run_realtime_cycle(main_loop)
        except Exception as e:
            print(f"[Realtime] loop error: {e}")
        interval = int(cfg.get("refresh_interval_sec", 60) or 60)
        realtime_stop_event.wait(max(1, interval))

def start_realtime_thread(main_loop):
    global realtime_thread
    if realtime_thread and realtime_thread.is_alive():
        return
    realtime_stop_event.clear()
    realtime_thread = threading.Thread(target=realtime_loop, args=(main_loop,), daemon=True)
    realtime_thread.start()

def stop_realtime_thread():
    realtime_stop_event.set()

# --- API路由 ---

@app.get("/")
async def get_index():
    with open(os.path.join(current_dir, "web_ui.html"), "r", encoding="utf-8") as f:
        return HTMLResponse(content=f.read())

@app.get("/api/db_config")
async def get_db_config_api():
    return get_db_config()

@app.post("/api/db_config")
async def save_db_config_api(new_config: dict):
    config = get_db_config()
    
    # 更新字段
    if "mode" in new_config: config["mode"] = new_config["mode"]
    if "dsn" in new_config: config["dsn"] = new_config["dsn"]
    if "selected_dsns" in new_config: config["selected_dsns"] = new_config["selected_dsns"]
    
    # 只要保存 DSN，就将其加入历史记录
    new_dsn = new_config.get("dsn")
    if new_dsn and new_dsn not in config["history"]:
        config["history"].append(new_dsn)
    
    # 确保 selected_dsns 中的也在 history 中（防止意外）
    for s_dsn in config.get("selected_dsns", []):
        if s_dsn not in config["history"]:
            config["history"].append(s_dsn)
        
    save_db_config(config)

    # 同步实时配置历史，保持两者一致
    rt_config = get_realtime_config()
    rt_config["history"] = list(config.get("history", []))
    save_realtime_config(rt_config)
    return {"status": "success"}

@app.get("/api/realtime_config")
async def get_realtime_config_api():
    return get_realtime_config()

@app.post("/api/realtime_config")
async def save_realtime_config_api(new_config: dict):
    config = get_realtime_config()
    if "enabled" in new_config: config["enabled"] = bool(new_config["enabled"])
    if "span_days" in new_config: config["span_days"] = int(new_config["span_days"])
    if "refresh_interval_sec" in new_config: config["refresh_interval_sec"] = int(new_config["refresh_interval_sec"])
    if "mode" in new_config: config["mode"] = new_config["mode"]
    if "dsn" in new_config: config["dsn"] = new_config["dsn"]
    if "selected_dsns" in new_config: config["selected_dsns"] = new_config["selected_dsns"]

    # 实时配置写入时，把历史写回主数据库配置，确保历史源统一
    db_config = get_db_config()
    db_changed = False

    new_dsn = new_config.get("dsn")
    if new_dsn and new_dsn not in db_config["history"]:
        db_config["history"].append(new_dsn)
        db_changed = True
    for s_dsn in config.get("selected_dsns", []):
        if s_dsn and s_dsn not in db_config["history"]:
            db_config["history"].append(s_dsn)
            db_changed = True

    if db_changed:
        save_db_config(db_config)

    config["history"] = list(db_config.get("history", []))

    save_realtime_config(config)
    return {"status": "success"}

@app.post("/api/realtime_test_db")
async def test_realtime_db_connection(config: dict):
    dsn = config.get("dsn")
    if not dsn:
        return JSONResponse({"status": "error", "message": "未提供 DSN"}, status_code=400)
    try:
        import psycopg2
        from urllib.parse import urlparse, unquote

        parsed = urlparse(dsn)
        params = {
            'host': parsed.hostname or 'localhost',
            'port': parsed.port or 5432,
            'database': parsed.path.lstrip('/') if parsed.path else None,
            'user': parsed.username,
            'password': unquote(parsed.password) if parsed.password else None,
            'connect_timeout': 5
        }
        params = {k: v for k, v in params.items() if v is not None}

        conn = psycopg2.connect(**params)
        conn.close()

        # 实时测试连接成功后，历史写入主数据库配置，再同步到实时配置
        db_config = get_db_config()
        if dsn not in db_config["history"]:
            db_config["history"].append(dsn)
            save_db_config(db_config)

        rt_config = get_realtime_config()
        rt_config["history"] = list(db_config.get("history", []))
        save_realtime_config(rt_config)

        return {"status": "success", "message": "数据库连接成功"}
    except Exception as e:
        return JSONResponse({"status": "error", "message": f"连接失败: {str(e)}"}, status_code=500)

@app.get("/api/realtime_state")
async def get_realtime_state_api():
    return _get_realtime_state_payload()

@app.get("/api/realtime_snapshot")
async def get_realtime_snapshot_api():
    snapshot = _load_realtime_snapshot()
    cfg = get_realtime_config()
    span_days = int(cfg.get("span_days", 1) or 1)
    start_d, end_d = _get_window_dates(span_days)
    base_meta = snapshot.get("meta", {}) or {}
    sell_data_all = snapshot.get("sell_data", []) or []
    buy_data_all = snapshot.get("buy_data", []) or []

    sell_data = _filter_snapshot_by_window(sell_data_all, start_d, end_d)
    buy_data = _filter_snapshot_by_window(buy_data_all, start_d, end_d)

    meta = {
        "window_start": start_d.isoformat(),
        "window_end": end_d.isoformat(),
        "span_days": span_days,
        "updated_at": base_meta.get("updated_at"),
        "sell_count": _count_offers(sell_data),
        "buy_count": _count_offers(buy_data)
    }

    return {"sell_data": sell_data, "buy_data": buy_data, "meta": meta}

@app.post("/api/realtime_ack")
async def realtime_ack_api():
    with realtime_lock:
        global realtime_state
        realtime_state["pending_count"] = 0
        realtime_state["pending_sell"] = 0
        realtime_state["pending_buy"] = 0
        save_realtime_state(realtime_state)
    return {"status": "success"}

@app.post("/api/test_db")
async def test_db_connection(config: dict):
    dsn = config.get("dsn")
    if not dsn:
        return JSONResponse({"status": "error", "message": "未提供 DSN"}, status_code=400)
    
    try:
        import psycopg2
        from urllib.parse import urlparse, unquote
        
        # 简单的解析逻辑复用 read_save1 的关键部分
        parsed = urlparse(dsn)
        params = {
            'host': parsed.hostname or 'localhost',
            'port': parsed.port or 5432,
            'database': parsed.path.lstrip('/') if parsed.path else None,
            'user': parsed.username,
            'password': unquote(parsed.password) if parsed.password else None,
            'connect_timeout': 5
        }
        params = {k: v for k, v in params.items() if v is not None}
        
        conn = psycopg2.connect(**params)
        conn.close()

        # 连接成功，记录到历史记录
        config = get_db_config()
        if dsn not in config["history"]:
            config["history"].append(dsn)
            save_db_config(config)

        return {"status": "success", "message": "数据库连接成功"}
    except Exception as e:
        return JSONResponse({"status": "error", "message": f"连接失败: {str(e)}"}, status_code=500)

@app.post("/api/start")
async def start_task(data: dict, background_tasks: BackgroundTasks):
    if status.is_running:
        return JSONResponse({"status": "error", "message": "已有任务正在运行中"}, status_code=400)
    
    status.is_running = True
    status.logs = []
    
    num = data.get("num", "0000")
    mode = data.get("mode", "both")
    threads = int(data.get("threads", 100))
    embed_threads = int(data.get("embed_threads", 10))
    top_k = int(data.get("top_k", 20))
    limit_val = data.get("limit")
    limit = int(limit_val) if limit_val and str(limit_val).strip() else None
    
    try:
        sd = datetime.strptime(data.get("start_date"), "%Y-%m-%d").date()
        ed = datetime.strptime(data.get("end_date"), "%Y-%m-%d").date()
    except:
        sd, ed = date.today(), date.today()

    # 获取当前运行的主事件循环
    main_loop = asyncio.get_running_loop()

    threading.Thread(
        target=sync_pipeline_runner, 
        args=(num, mode, sd, ed, threads, embed_threads, top_k, limit, main_loop), 
        daemon=True
    ).start()
    return {"status": "success", "message": "任务已启动"}

@app.get("/api/history")
async def get_history():
    """获取所有历史任务"""
    history = []
    try:
        if os.path.exists(WEB_DATA_DIR):
            for item in os.listdir(WEB_DATA_DIR):
                if item.startswith("task_"):
                    try:
                        num = item.replace("task_", "")
                        meta = load_task_meta(num)
                        if meta:
                            # 鲁棒性检查：确保 status.current_task_meta 存在且匹配
                            if (status.is_running and 
                                status.current_task_meta and 
                                meta.get("num") == status.current_task_meta.get("num")):
                                meta["status"] = "running"
                                meta["progress"] = status.progress
                            history.append(meta)
                    except Exception as e:
                        print(f"Error processing history item {item}: {e}")
        
        # 按创建时间倒序
        history.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    except Exception as e:
        print(f"Global error in get_history: {e}")
        # 如果全局出错，至少返回已收集的部分
    return history

@app.delete("/api/history/{num}")
async def delete_history(num: str):
    """删除历史任务"""
    task_dir = get_task_dir(num)
    if not os.path.exists(task_dir):
        return JSONResponse({"status": "error", "message": "任务不存在"}, status_code=404)
        
    try:
        # Windows 下 chroma_db 经常被进程锁定导致无法直接删除
        # 我们尝试使用带重试的删除逻辑
        def remove_readonly(func, path, _):
            import os
            import stat
            os.chmod(path, stat.S_IWRITE)
            func(path)

        # 尝试多次删除，因为 ChromaDB 释放文件句柄可能有延迟
        max_retries = 3
        for i in range(max_retries):
            try:
                shutil.rmtree(task_dir, onerror=remove_readonly)
                return {"status": "success", "message": f"任务 {num} 已成功删除"}
            except PermissionError as e:
                if i == max_retries - 1:
                    return JSONResponse({
                        "status": "error", 
                        "message": f"无法删除：文件正在被其他程序使用 ({num})。请稍后重试或尝试重启服务器。"
                    }, status_code=500)
                await asyncio.sleep(1) # 等待一秒再重试
            except Exception as e:
                return JSONResponse({"status": "error", "message": f"删除失败: {str(e)}"}, status_code=500)
                
    except Exception as e:
        return JSONResponse({"status": "error", "message": f"系统错误: {str(e)}"}, status_code=500)

@app.get("/api/results/{num}")
async def get_results(num: str):
    result_path = get_result_path(num)
    meta = load_task_meta(num)
    
    # 读取买卖双方的原始提取数据
    buy_path, sell_path = get_buy_sell_paths(num)
    buy_data = []
    sell_data = []
    try:
        if os.path.exists(buy_path):
            with open(buy_path, "r", encoding="utf-8") as f:
                buy_data = json.load(f)
        if os.path.exists(sell_path):
            with open(sell_path, "r", encoding="utf-8") as f:
                sell_data = json.load(f)
    except Exception as e:
        print(f"Error reading source files for task {num}: {e}")
    
    # 构建产品到 source_indices 的映射（用于对单模式补充详情）
    product_source_map = {}
    for item in buy_data:
        p_name = item.get("product_name")
        if p_name:
            for offer in item.get("offers", []):
                key = f"{p_name}_{offer.get('supplier')}"
                product_source_map[key] = {
                    "_source_indices": offer.get("_source_indices", []),
                    "_original_messages": offer.get("_original_messages", [])
                }
    for item in sell_data:
        p_name = item.get("product_name")
        if p_name:
            for offer in item.get("offers", []):
                key = f"{p_name}_{offer.get('supplier')}"
                product_source_map[key] = {
                    "_source_indices": offer.get("_source_indices", []),
                    "_original_messages": offer.get("_original_messages", [])
                }
    
    # 处理对单模式结果 (Match Mode)
    match_data = []
    if os.path.exists(result_path):
        try:
            with open(result_path, "r", encoding="utf-8") as f:
                match_data = json.load(f)
            
            # 补充 source_indices 到匹配结果
            for item in match_data:
                demand = item.get("_original_query", {})
                if "source_indices" not in demand:
                    demand["source_indices"] = demand.get("_source_indices", [])
                
                for offer in item.get("matched_offers", []):
                    key = f"{offer.get('product_name')}_{offer.get('supplier')}"
                    if key in product_source_map and "_source_indices" not in offer:
                        offer["_source_indices"] = product_source_map[key]["_source_indices"]
                        offer["_original_messages"] = product_source_map[key]["_original_messages"]
        except Exception as e:
            print(f"Error processing match data: {e}")

    # 返回结构包含对单数据、全量供货数据（找货模式用）和元数据
    return {
        "data": match_data,
        "sell_data": sell_data,
        "meta": meta
    }

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    status.connections.add(websocket)
    try:
        await websocket.send_json({
            "type": "init", 
            "data": {
                "logs": status.logs, 
                "progress": status.progress, 
                "isRunning": status.is_running,
                "stats": status.current_task_meta.get("stats") if status.current_task_meta else None,
                "realtime": _get_realtime_state_payload()
            }
        })
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        status.connections.remove(websocket)

if __name__ == "__main__":
    # 自动检测 SSL 证书实现局域网 HTTPS
    cert_file = os.path.join(current_dir, "cert.pem")
    key_file = os.path.join(current_dir, "key.pem")
    
    config = {
        "app": "web_server:app",
        "host": "0.0.0.0",
        "port": 8000,
        "reload": False
    }
    
    if os.path.exists(cert_file) and os.path.exists(key_file):
        print("🔒 检测到 SSL 证书，正在启动 HTTPS 模式...")
        config["ssl_certfile"] = cert_file
        config["ssl_keyfile"] = key_file
    else:
        print("🔓 未检测到证书，以 HTTP 模式启动。若需局域网置顶功能，建议配置 HTTPS 或查看网页设置指南。")
        
    uvicorn.run(**config)
