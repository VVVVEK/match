import os
import sys
import json
import argparse
import threading
import queue
import time
from openai import OpenAI
from llm_local_config import get_llm_settings, get_prompt

# Default API settings
_llm_settings = get_llm_settings()
DEFAULT_MODEL = _llm_settings.get("model", "qwen3-235b-a22b-instruct-2507")
DEFAULT_API_KEY = _llm_settings.get("api_key", "")
DEFAULT_BASE_URL = _llm_settings.get("base_url", "https://dashscope.aliyuncs.com/compatible-mode/v1")
DEFAULT_TEMPERATURE = float(_llm_settings.get("temperature", 0.2) or 0.2)
DEFAULT_STEP1_PROMPT = get_prompt("step1")
DEFAULT_JSONL_FILENAME = "messages.jsonl"
MAX_RETRIES = 3
MAX_THREADS = 5 
MAX_CONTENT_LENGTH = 15000 

# --- UI 全局状态 ---
ui_lock = threading.Lock()
recent_logs = [""] * 5

def add_ui_log(msg, callback=None, level="info"):
    with ui_lock:
        recent_logs.pop(0)
        recent_logs.append(msg)
    if callback:
        try: 
            callback(msg, level)
        except TypeError:
            # 如果回调不支持 level 参数，则只传 msg
            try:
                callback(msg)
            except Exception as e:
                print(f"Log callback error: {e}")
        except Exception as e:
            print(f"Log callback error: {e}")

class DifyClient:
    def __init__(self, base_url, api_key, model=DEFAULT_MODEL, system_prompt=DEFAULT_STEP1_PROMPT, temperature=DEFAULT_TEMPERATURE):
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.model = model
        self.system_prompt = system_prompt or ""
        self.temperature = temperature
        self.client = OpenAI(api_key=self.api_key, base_url=self.base_url)

    def collect_answer_stream(self, query, user="abc-123"):
        try:
            messages = []
            if self.system_prompt:
                messages.append({"role": "system", "content": self.system_prompt})
            messages.append({"role": "user", "content": query})

            resp = self.client.chat.completions.create(
                model=self.model,
                messages=messages,
                temperature=self.temperature,
                stream=False,
                user=user,
            )
            text = (resp.choices[0].message.content or "") if resp and resp.choices else ""
            return 0, text
        except Exception as e:
            if "timed out" in str(e).lower():
                return 504, str(e)
            return 500, str(e)

def worker_thread(client, task_queue, result_queue, thread_id, log_callback=None):
    while True:
        try:
            task = task_queue.get(timeout=3)
        except queue.Empty:
            break

        if task is None:
            task_queue.task_done()
            break

        line_no, sender_id, query, original_msgs, msg_dates = task
        clean_sid = str(sender_id).replace('\n', ' ').strip()[:30]
        msg = f"Thread-{thread_id:03} | 处理 Line {line_no:04}: {clean_sid}"
        add_ui_log(msg, log_callback)

        if len(query) > MAX_CONTENT_LENGTH:
            query = query[:MAX_CONTENT_LENGTH]

        success = False
        last_err = ""
        for attempt in range(1, MAX_RETRIES + 1):
            code, answer_text = client.collect_answer_stream(query)
            if code == 0:
                cleaned_text = answer_text
                if "<think>" in cleaned_text and "</think>" in cleaned_text:
                    try:
                        parts = cleaned_text.split("</think>", 1)
                        if len(parts) > 1:
                            cleaned_text = parts[1].strip()
                    except: pass

                cleaned_text = cleaned_text.strip()
                if cleaned_text.startswith("```"):
                    lines = cleaned_text.splitlines()
                    if len(lines) >= 2 and lines[0].startswith("```"):
                        content_lines = lines[1:]
                        if content_lines and content_lines[-1].strip() == "```":
                            cleaned_text = "\n".join(content_lines[:-1]).strip()
                        else:
                            cleaned_text = cleaned_text.replace("```json", "").replace("```", "").strip()
                    else:
                        cleaned_text = cleaned_text.replace("```json", "").replace("```", "").strip()

                try:
                    parsed = json.loads(cleaned_text)
                    if isinstance(parsed, list):
                        for item in parsed:
                            if not isinstance(item, dict): continue
                            source_indices = item.get("source_indices", []) or []
                            source_dates = []
                            if msg_dates and source_indices:
                                for idx in source_indices:
                                    if isinstance(idx, int) and 0 <= idx < len(msg_dates):
                                        d = msg_dates[idx]
                                        if d: source_dates.append(d)
                            source_date_max = max(source_dates) if source_dates else None

                            result_data = {
                                "product_name": item.get("product_name"),
                                "supplier": item.get("sender_id"),
                                "price": item.get("price"),
                                "trade_type": item.get("trade_type"),
                                "amount": item.get("amount"),
                                "_source_indices": source_indices,
                                "_source_dates": source_dates,
                                "_source_date_max": source_date_max,
                                "_original_messages": original_msgs
                            }
                            result_queue.put(result_data)
                        success = True
                        break
                    elif isinstance(parsed, dict) and not parsed:
                        success = True
                        break
                    else:
                        last_err = "返回非 JSON 数组"
                except json.JSONDecodeError:
                    last_err = f"JSON解析失败"
            else:
                last_err = f"API错误 code={code}"
            
            if attempt < MAX_RETRIES:
                time.sleep(2 ** attempt)

        if not success:
            add_ui_log(f"Thread-{thread_id:03} | ❌ Line {line_no} 失败: {last_err}", log_callback)
        
        task_queue.task_done()

def aggregate_and_save(all_results, input_file):
    buys = [r for r in all_results if r.get("trade_type") == "买"]
    sells = [r for r in all_results if r.get("trade_type") == "卖"]

    def group_by_product(items):
        products = {}
        for item in items:
            p_name = item.get("product_name")
            if not p_name: continue
            if p_name not in products:
                # 收集该产品的所有原始消息和索引
                products[p_name] = {"product_name": p_name, "offers": [], "_original_messages": [], "_source_indices": []}
            offer = {k: v for k, v in item.items() if k not in ["product_name", "trade_type", "_original_messages", "_source_indices"]}
            products[p_name]["offers"].append(offer)
            # 合并原始消息（去重）
            if item.get("_original_messages"):
                for msg in item["_original_messages"]:
                    if msg not in products[p_name]["_original_messages"]:
                        products[p_name]["_original_messages"].append(msg)
            # 合并 source_indices（去重）
            if item.get("_source_indices"):
                for idx in item["_source_indices"]:
                    if idx not in products[p_name]["_source_indices"]:
                        products[p_name]["_source_indices"].append(idx)
        # 将原始消息和索引移到 offers 级别，方便后续处理
        for p_name in products:
            msgs = products[p_name].pop("_original_messages", [])
            indices = products[p_name].pop("_source_indices", [])
            for offer in products[p_name]["offers"]:
                offer["_original_messages"] = msgs
                offer["_source_indices"] = indices
        return list(products.values())

    aggregated_buys = group_by_product(buys)
    aggregated_sells = group_by_product(sells)

    base_name = os.path.splitext(os.path.basename(input_file))[0]
    buy_file = f"{base_name}_buy.json"
    sell_file = f"{base_name}_sell.json"

    with open(buy_file, 'w', encoding='utf-8') as f:
        json.dump(aggregated_buys, f, ensure_ascii=False, indent=2)
    with open(sell_file, 'w', encoding='utf-8') as f:
        json.dump(aggregated_sells, f, ensure_ascii=False, indent=2)

    return buy_file, sell_file

def format_time(seconds):
    if seconds < 60: return f"{int(seconds)}s"
    m, s = divmod(int(seconds), 60)
    h, m = divmod(m, 60)
    if h > 0: return f"{h}h{m}m"
    return f"{m}m{s}s"

def run_batch_analysis(input_file, api_key=DEFAULT_API_KEY, base_url=DEFAULT_BASE_URL, threads=MAX_THREADS, limit=None, log_callback=None, progress_callback=None, phase_name="步骤2: 信息提取", model=DEFAULT_MODEL, system_prompt=DEFAULT_STEP1_PROMPT, temperature=DEFAULT_TEMPERATURE):
    if not os.path.exists(input_file):
        print(f"Error: 文件 {input_file} 不存在。")
        return None, None

    if not api_key:
        raise ValueError("LLM API key 为空，请在 llm_config.json 或参数中配置")

    client = DifyClient(base_url, api_key, model=model, system_prompt=system_prompt, temperature=temperature)
    task_queue = queue.Queue()
    result_queue = queue.Queue()

    worker_threads = []
    for i in range(threads):
        t = threading.Thread(target=worker_thread, args=(client, task_queue, result_queue, i, log_callback), daemon=True)
        t.start()
        worker_threads.append(t)

    total_tasks = 0
    with open(input_file, 'r', encoding='utf-8') as f:
        for line_no, line in enumerate(f, start=1):
            if limit and total_tasks >= limit: break
            line = line.strip()
            if not line: continue
            try:
                obj = json.loads(line)
                sender_id = obj.get("sender_id")
                msgs = obj.get("message_content", [])
                if msgs:
                    msg_dates = []
                    original_msgs = []
                    if isinstance(msgs[0], dict):
                        msgs_with_index = []
                        for i, msg in enumerate(msgs):
                            text = str(msg.get("text", "")).strip()
                            msg_date = msg.get("date")
                            msgs_with_index.append({"idx": i, "text": text, "date": msg_date})
                            original_msgs.append(text)
                            msg_dates.append(msg_date)
                    else:
                        msgs_with_index = [{"idx": i, "text": msg} for i, msg in enumerate(msgs)]
                        original_msgs = msgs
                        msg_dates = [None] * len(msgs)

                    query_obj = {"sender_id": sender_id, "message_content": msgs_with_index}
                    query = json.dumps(query_obj, ensure_ascii=False)
                    task_queue.put((line_no, sender_id, query, original_msgs, msg_dates))
                    total_tasks += 1
            except: pass

    if log_callback: log_callback(f"任务加载完成: {total_tasks} 条，开始并发分析...")
    print(f"任务加载完成: {total_tasks} 条，正在处理 (Ctrl+C 彻底终止)...")
    print("\n" * 7)
    
    start_time = time.time()

    try:
        while task_queue.unfinished_tasks > 0:
            remaining = task_queue.unfinished_tasks
            completed = total_tasks - remaining
            percent = (completed / total_tasks) * 100
            
            elapsed = time.time() - start_time
            if completed > 0:
                rate = completed / elapsed
                eta_secs = remaining / rate
                eta_str = format_time(eta_secs)
            else:
                eta_str = "--"
            
            if progress_callback:
                progress_callback({
                    "phase": phase_name,
                    "completed": completed,
                    "total": total_tasks,
                    "percent": percent,
                    "eta": eta_str
                })
            
            # 构建进度信息并发送到前端
            bar_len = 25
            filled_len = int(bar_len * completed // total_tasks)
            bar = '█' * filled_len + '-' * (bar_len - filled_len)
            progress_msg = f"进度: |{bar}| {percent:.1f}% ({completed}/{total_tasks}) ETA: {eta_str}"
            
            # 发送最近的5条日志 + 进度条到前端
            with ui_lock:
                sys.stdout.write("\033[7A") 
                for log in recent_logs:
                    sys.stdout.write(f"\033[K{log}\n")
                sys.stdout.write("\033[K" + "-"*40 + "\n")
                sys.stdout.write(f"\033[K{progress_msg}")
                sys.stdout.flush()
            
            # 发送进度到前端日志（已禁用，因为 Web UI 已有图形进度条）
            # if log_callback and (completed % 5 == 0 or completed == total_offers):
            #     log_callback(progress_msg)
            
            time.sleep(0.5)
        
        if log_callback: log_callback(f"Phase 2 完成，用时 {format_time(time.time()-start_time)}")
        sys.stdout.write(f"\n\n[Phase 2] 处理完成，用时 {format_time(time.time()-start_time)}\n")
    except KeyboardInterrupt:
        print("\n\n🛑 检测到中断信号，正在立即强制停止所有进程...")
        os._exit(1)

    for _ in range(threads): task_queue.put(None)
    for t in worker_threads: t.join(timeout=1)

    all_results = []
    while not result_queue.empty():
        all_results.append(result_queue.get())

    if all_results:
        return aggregate_and_save(all_results, input_file)
    return None, None

def main():
    parser = argparse.ArgumentParser(description="Concurrent LLM Analysis Batch Tool")
    parser.add_argument("--base-url", default=os.environ.get("OPENAI_BASE_URL", os.environ.get("DIFY_BASE_URL", DEFAULT_BASE_URL)))
    parser.add_argument("--api-key", default=os.environ.get("OPENAI_API_KEY", os.environ.get("DIFY_API_KEY", DEFAULT_API_KEY)))
    parser.add_argument("--model", default=os.environ.get("OPENAI_MODEL", DEFAULT_MODEL))
    parser.add_argument("--input", help="Input JSONL file")
    parser.add_argument("--threads", type=int, default=MAX_THREADS)
    parser.add_argument("--limit", type=int, default=None)
    
    args = parser.parse_args()
    input_file = args.input
    if not input_file:
        sel = input("请输入要读取的 JSONL 编号 (回车默认 messages.jsonl): ").strip()
        input_file = f"messages{sel}.jsonl" if sel else DEFAULT_JSONL_FILENAME

    try:
        buy_f, sell_f = run_batch_analysis(input_file, args.api_key, args.base_url, args.threads, args.limit, model=args.model)
        if buy_f:
            print(f"分析完成！结果已保存至 {buy_f} 和 {sell_f}")
    except KeyboardInterrupt:
        os._exit(1)

if __name__ == "__main__":
    main()
