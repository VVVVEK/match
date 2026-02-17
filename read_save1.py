"""
说明：模块化版本，支持 Web 回调
"""

import os
import sys
import json
from datetime import date, datetime
from typing import Dict, List, Tuple
from urllib.parse import urlparse, unquote

# 设置环境编码
if sys.platform == 'win32':
    import locale
    try:
        if sys.stdout.encoding != 'utf-8':
            os.environ['PYTHONIOENCODING'] = 'utf-8'
        problematic_vars = ['PGPASSFILE', 'PGPASSWORD', 'PGUSER', 'PGHOST', 'PGDATABASE']
        for var in problematic_vars:
            if var in os.environ:
                try:
                    val = os.environ[var]
                    if isinstance(val, bytes):
                        val = val.decode('utf-8', errors='ignore')
                    else:
                        val = str(val).encode('utf-8', errors='ignore').decode('utf-8')
                    os.environ[var] = val
                except Exception:
                    del os.environ[var]
    except Exception:
        pass

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import cursor as PgCursor

BLOCKED_SENDER_KEYWORDS = ["鼎辉", "比特", "中合", "云小圈", "鼎算", "星空", "星熠", "极光"]

def _get_default_dsn() -> str:
    env_dsn = os.environ.get("PG_DSN")
    if env_dsn:
        try:
            if isinstance(env_dsn, bytes): return env_dsn.decode('utf-8')
            return str(env_dsn).encode('utf-8', errors='ignore').decode('utf-8')
        except: pass
    return "postgresql://postgres:cfzs123@192.168.1.188:5432/postgres"

DEFAULT_PG_DSN = _get_default_dsn()
DEFAULT_PG_SCHEMA = os.environ.get("PG_SCHEMA", "public")

def _detect_timestamp_mode(cur: PgCursor, schema_name: str, table_name: str) -> Tuple[str, list]:
    ts_col = sql.Identifier("timestamp")
    table_ident = sql.Identifier(schema_name, table_name)
    query = sql.SQL("SELECT {ts} FROM {table} WHERE {ts} IS NOT NULL LIMIT 5").format(ts=ts_col, table=table_ident)
    try:
        cur.execute(query)
        samples = [row[0] for row in cur.fetchall()]
    except: samples = []

    mode = "text"
    for v in samples:
        if v is None: continue
        if isinstance(v, datetime):
            mode = "timestamp"
            break
        s = str(v).strip()
        if "-" in s:
            mode = "text"
            break
        if s.isdigit():
            if len(s) >= 13: mode = "epoch_ms"
            else: mode = "epoch_s"
            break
        mode = "text"
        break
    return mode, samples

def _parse_date_input() -> Tuple[date, date, str]:
    try:
        inp = input("请输入日期或日期范围 (YYYY-MM-DD 或 YYYY-MM-DD~YYYY-MM-DD，回车默认当天): ").strip()
    except: inp = ""
    if not inp:
        d = date.today()
        return d, d, d.isoformat()
    if "~" in inp:
        left, right = [x.strip() for x in inp.split("~", 1)]
        start = datetime.strptime(left, "%Y-%m-%d").date()
        end = datetime.strptime(right, "%Y-%m-%d").date()
        if end < start: start, end = end, start
        return start, end, f"{start.isoformat()}~{end.isoformat()}"
    d = datetime.strptime(inp, "%Y-%m-%d").date()
    return d, d, d.isoformat()

def _is_blocked_sender(sender_id: str) -> bool:
    if sender_id is None: return False
    s_lower = str(sender_id).lower()
    for kw in BLOCKED_SENDER_KEYWORDS:
        if not kw: continue
        if kw.lower() in s_lower: return True
    return False

def _parse_dsn_safe(db_dsn: str) -> dict:
    if isinstance(db_dsn, bytes): db_dsn = db_dsn.decode('utf-8', errors='ignore')
    else: db_dsn = str(db_dsn).encode('utf-8', errors='ignore').decode('utf-8')
    try: parsed = urlparse(db_dsn)
    except Exception as e: raise ValueError(f"无法解析 DSN 字符串: {e}")
    host = parsed.hostname or 'localhost'
    port = parsed.port or 5432
    database = parsed.path.lstrip('/') if parsed.path else None
    user = parsed.username
    password = unquote(parsed.password) if parsed.password else None
    params = {}
    if host: params['host'] = str(host).encode('utf-8', errors='ignore').decode('utf-8')
    if port: params['port'] = int(port)
    if database: params['database'] = str(database).encode('utf-8', errors='ignore').decode('utf-8')
    if user: params['user'] = str(user).encode('utf-8', errors='ignore').decode('utf-8')
    if password: params['password'] = str(password).encode('utf-8', errors='ignore').decode('utf-8')
    return params

def _safe_connect(db_dsn: str):
    import time
    saved_env = {}
    if sys.platform == 'win32':
        try:
            import locale
            locale.setlocale(locale.LC_ALL, 'en_US.UTF-8')
        except: pass
    pg_env_vars = ['PGPASSFILE', 'PGPASSWORD', 'PGUSER', 'PGHOST', 'PGPORT', 'PGDATABASE', 'PGSSLMODE']
    for var in pg_env_vars:
        if var in os.environ:
            saved_env[var] = os.environ[var]
            del os.environ[var]
    try:
        params = _parse_dsn_safe(db_dsn)
        minimal_params = {
            'host': params.get('host', 'localhost'),
            'port': params.get('port', 5432),
            'database': params.get('database'),
            'user': params.get('user'),
            'password': params.get('password'),
            'options': '-c client_encoding=UTF8'
        }
        minimal_params = {k: v for k, v in minimal_params.items() if v is not None}
        
        # 重试机制：重试3次，每次间隔3s (共尝试4次)
        max_retries = 3
        retry_interval = 3
        last_error = None
        
        for attempt in range(max_retries + 1):
            try:
                conn = psycopg2.connect(**minimal_params)
                conn.set_client_encoding('UTF8')
                return conn
            except Exception as e:
                last_error = e
                if attempt < max_retries:
                    print(f"连接数据库失败，{retry_interval}秒后重试 ({attempt + 1}/{max_retries})... 错误: {e}")
                    time.sleep(retry_interval)
        
        raise ConnectionError(f"无法连接到 PostgreSQL (已尝试{max_retries + 1}次): {last_error}")

    except Exception as e:
        raise ConnectionError(f"无法连接到 PostgreSQL: {e}")
    finally:
        for var, value in saved_env.items(): os.environ[var] = value

def export_messages(
    db_dsn: str | List[str] = DEFAULT_PG_DSN,
    output_path: str = 'messages.jsonl',
    schema_name: str | None = None,
    mode: str | None = None,
    start_date_obj: date | None = None,
    end_date_obj: date | None = None,
    log_callback = None
) -> None:
    schema = schema_name or DEFAULT_PG_SCHEMA
    if not db_dsn: raise ValueError("未提供 PostgreSQL 连接字符串。")
    
    # 统一转为列表处理
    dsns = [db_dsn] if isinstance(db_dsn, str) else db_dsn
    
    user_input = mode or "both"
    
    tables_to_query = []
    if user_input in {'group', 'both'}: tables_to_query.append(('group_chat_records', 'sender_id'))
    if user_input in {'user', 'both'}: tables_to_query.append(('user_chat_records', 'user_id'))

    # 全局聚合：sender_id -> [unique_messages]
    # 我们按照 (sender_id) 聚合，跨库去重
    global_aggregated = {}
    global_seen = {} # (sender_id, message_content) -> bool

    for current_dsn in dsns:
        try:
            if log_callback: log_callback(f"正在连接数据库: {current_dsn.split('@')[-1]}") # 简略显示地址
            with _safe_connect(current_dsn) as con:
                cur = con.cursor()
                first_table = tables_to_query[0][0]
                ts_mode, _ = _detect_timestamp_mode(cur, schema, first_table)
                
                start_date, end_date = start_date_obj, end_date_obj
                if not start_date:
                    start_date = end_date = date.today()

                timestamp_col = sql.Identifier("timestamp")
                if ts_mode in {"text", "timestamp"}:
                    if start_date == end_date:
                        ts_condition = sql.SQL("substr({ts}::text, 1, 10) = %s").format(ts=timestamp_col)
                        ts_params = [start_date.isoformat()]
                    else:
                        ts_condition = sql.SQL("substr({ts}::text, 1, 10) BETWEEN %s AND %s").format(ts=timestamp_col)
                        ts_params = [start_date.isoformat(), end_date.isoformat()]
                else:
                    start_dt = datetime.combine(start_date, datetime.min.time())
                    end_dt = datetime.combine(end_date, datetime.max.time())
                    s_val = int(start_dt.timestamp()) * (1000 if ts_mode=="epoch_ms" else 1)
                    e_val = int(end_dt.timestamp()) * (1000 if ts_mode=="epoch_ms" else 1)
                    ts_condition = sql.SQL("{ts} BETWEEN %s AND %s").format(ts=timestamp_col)
                    ts_params = [s_val, e_val]

                for table_body, id_col in tables_to_query:
                    cur.execute(sql.SQL("SELECT source, {id}, message_content FROM {t} WHERE {c}").format(
                        id=sql.Identifier(id_col), t=sql.Identifier(schema, table_body), c=ts_condition), tuple(ts_params))
                    
                    fetch_count = 0
                    for source, ident, content in cur:
                        if not ident: continue
                        sid = str(ident).strip()
                        if sid.lower() in {"self", "system"} or _is_blocked_sender(sid): continue
                        
                        msg = str(content).strip() if content else ""
                        if not msg: continue
                        
                        fetch_count += 1
                        
                        # 跨库全局去重：同一个用户发送的相同消息只保留一份
                        seen_key = (sid, msg)
                        if seen_key not in global_seen:
                            if sid not in global_aggregated:
                                global_aggregated[sid] = []
                            global_aggregated[sid].append(msg)
                            global_seen[seen_key] = True
                    
                    if log_callback: log_callback(f"从表 {table_body} 提取了 {fetch_count} 条记录")
        except Exception as e:
            if log_callback: log_callback(f"处理数据库 {current_dsn} 时出错: {e}", "error")
            continue

    with open(output_path, 'w', encoding='utf-8') as f:
        # 按照 sender_id 排序输出
        for sid in sorted(global_aggregated.keys()):
            # 为了保持兼容性，source 字段填入 "Multiple" (如果是多库) 或 保持原本逻辑
            # 由于现在是跨库跨组聚合，统一标识
            out_obj = {
                'source': 'Combined', 
                'sender_id': sid, 
                "message_content": global_aggregated[sid], 
                "count": len(global_aggregated[sid])
            }
            f.write(json.dumps(out_obj, ensure_ascii=False) + "\n")
            
    if log_callback: log_callback(f"跨库数据合并完成，共计 {len(global_aggregated)} 位用户，输出至: {output_path}")

if __name__ == "__main__":
    export_messages()
