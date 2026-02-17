import os
import sys
import json
import argparse
import threading
import queue
import time
from typing import List, Dict, Any
from openai import OpenAI
import chromadb
from chromadb.config import Settings
from llm_local_config import get_llm_settings, get_prompt

# --- 默认配置 ---
_llm_settings = get_llm_settings()
DEFAULT_ALIYUN_API_KEY = _llm_settings.get("api_key", "")
DEFAULT_ALIYUN_BASE_URL = _llm_settings.get("base_url", "https://dashscope.aliyuncs.com/compatible-mode/v1")
DEFAULT_DIFY_API_KEY = _llm_settings.get("api_key", "")
DEFAULT_DIFY_BASE_URL = _llm_settings.get("base_url", "https://dashscope.aliyuncs.com/compatible-mode/v1")
DEFAULT_CHAT_MODEL = _llm_settings.get("model", "qwen3-235b-a22b-instruct-2507")
DEFAULT_CHAT_TEMPERATURE = float(_llm_settings.get("temperature", 0.2) or 0.2)
DEFAULT_STEP2_PROMPT = get_prompt("step2")
EMBEDDING_MODEL = "text-embedding-v4"
TOP_K = 20
default_top_k = TOP_K
MAX_THREADS = 100

# --- 辅助类：Embedding 客户端 ---
class EmbeddingClient:
    def __init__(self, api_key: str, base_url: str, concurrency: int = 10):
        self.client = OpenAI(api_key=api_key, base_url=base_url)
        self.cache = {}
        self.lock = threading.Lock()
        self.semaphore = threading.Semaphore(concurrency)

    def get_embedding(self, text: str) -> List[float]:
        if not text: return []
        with self.lock:
            if text in self.cache: return self.cache[text]
        
        max_retries = 5
        for attempt in range(max_retries):
            try:
                with self.semaphore:
                    resp = self.client.embeddings.create(model=EMBEDDING_MODEL, input=text)
                vec = resp.data[0].embedding
                with self.lock: self.cache[text] = vec
                return vec
            except Exception as e:
                err_msg = str(e)
                if "429" in err_msg or "limit_requests" in err_msg:
                    wait_time = (2 ** attempt) + (time.time() % 1)
                    time.sleep(wait_time)
                else:
                    print(f"Embedding Error: {e}")
                    break
        return []

# --- 辅助类：Dify 客户端 ---
class DifyClient:
    def __init__(self, base_url: str, api_key: str, model: str = DEFAULT_CHAT_MODEL, system_prompt: str = DEFAULT_STEP2_PROMPT, temperature: float = DEFAULT_CHAT_TEMPERATURE):
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.model = model
        self.system_prompt = system_prompt or ""
        self.temperature = temperature
        self.client = OpenAI(api_key=self.api_key, base_url=self.base_url)

    def chat_sync(self, query: str, user="match-engine"):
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
            return (resp.choices[0].message.content or "") if resp and resp.choices else ""
        except Exception as e:
            return f"Error: {e}"

# --- 核心逻辑 ---

from concurrent.futures import ThreadPoolExecutor

def load_sell_to_chroma(sell_file: str, db_path: str, embed_client: EmbeddingClient, threads: int = 10, log_callback=None, stats_callback=None, progress_callback=None):
    collection_name = "hardware_offers"
    
    if log_callback: log_callback(f"正在启动供应数据向量化 (线程数: {threads}): {sell_file}")
    print(f"正在加载供应数据并进行向量化: {sell_file}")
    
    chroma_client = chromadb.PersistentClient(path=db_path)
    try: chroma_client.delete_collection(collection_name)
    except: pass
    collection = chroma_client.create_collection(name=collection_name)

    with open(sell_file, 'r', encoding='utf-8') as f:
        sell_data = json.load(f)

    total_products = len(sell_data)
    if total_products == 0: return collection

    status = {"count": 0, "total_embedded": 0, "start_time": time.time()}
    lock = threading.Lock()

    def process_product(product, product_idx):
        p_name = product.get("product_name")
        offers = product.get("offers", [])
        if not p_name or not offers:
            with lock: status["count"] += 1
            return

        vec = embed_client.get_embedding(p_name)
        if not vec:
            with lock: status["count"] += 1
            return

        # 准备批量数据
        ids, embeddings, metadatas, documents = [], [], [], []
        for idx, offer in enumerate(offers):
            doc_id = f"offer_{product_idx}_{idx}"
            metadata = {
                "product_name": p_name,
                "supplier": str(offer.get("supplier", "未知")),
                "price": str(offer.get("price", "无")),
                "amount": str(offer.get("amount", "无")),
                "_source_indices": json.dumps(offer.get("_source_indices", [])),
                "_original_messages": json.dumps(offer.get("_original_messages", []))
            }
            ids.append(doc_id)
            embeddings.append(vec)
            metadatas.append(metadata)
            documents.append(p_name)
        
        collection.add(ids=ids, embeddings=embeddings, metadatas=metadatas, documents=documents)
        
        with lock:
            status["count"] += 1
            status["total_embedded"] += len(ids)
            
            # 计算进度和 ETA
            count = status["count"]
            percent = (count / total_products) * 100
            elapsed = time.time() - status["start_time"]
            rate = count / elapsed if elapsed > 0 else 0
            eta_secs = (total_products - count) / rate if rate > 0 else 0
            eta_str = format_time(eta_secs)
            
            if progress_callback:
                progress_callback({
                    "completed": count,
                    "total": total_products,
                    "percent": percent,
                    "eta": eta_str
                })
                
            if count % 20 == 0 or count == total_products: 
                msg = f"向量化进度: {count}/{total_products} ({percent:.1f}%) | ETA: {eta_str}"
                if log_callback: log_callback(msg)
                print(msg)

    with ThreadPoolExecutor(max_workers=threads) as executor:
        for i, product in enumerate(sell_data):
            executor.submit(process_product, product, i)
    
    if stats_callback:
        stats_callback({"embedded_offers": status["total_embedded"]})
    
    return collection

def match_worker(task_queue, result_queue, collection, embed_client, dify_client, top_k=TOP_K, log_callback=None):
    while True:
        try: task = task_queue.get(timeout=3)
        except queue.Empty: break
        if task is None:
            task_queue.task_done()
            break

        p_name = task.get("product_name")
        b_offer = task.get("offer")
        buyer_id = str(b_offer.get('supplier', '未知'))
        demand_desc = f"产品: {p_name}, 需求量: {b_offer.get('amount', '无')}, 买家: {buyer_id}"

        q_vec = embed_client.get_embedding(p_name)
        if not q_vec:
            task_queue.task_done()
            continue
        
        results = collection.query(query_embeddings=[q_vec], n_results=top_k)
        candidates = []
        for i in range(len(results['ids'][0])):
            meta = results['metadatas'][0][i]
            candidates.append({
                "product": meta.get("product_name"),
                "supplier": meta.get("supplier"),
                "price": meta.get("price"),
                "stock": meta.get("amount"),
                "_source_indices": json.loads(meta.get("_source_indices", "[]")),
                "_original_messages": json.loads(meta.get("_original_messages", "[]"))
            })
        
        # 构建给 LLM 的候选列表（不包含内部字段）
        candidates_for_llm = [{k: v for k, v in c.items() if not k.startswith('_')} for c in candidates]
        
        prompt = f"""
【用户需求】
{demand_desc}

【候选供应列表 (Top-{top_k})】
{json.dumps(candidates_for_llm, ensure_ascii=False, indent=2)}

请根据上述信息判断匹配度，并在输出的 JSON 的 demand_info 中务必包含 buyer (需求用户) 字段。
输出格式示例：
{{
  "demand_info": {{ "product": "{p_name}", "amount": "{b_offer.get('amount', '无')}", "buyer": "{buyer_id}" }},
  "matched_offers": [
    {{
      "product_name": "供应端产品名",
      "supplier": "供应商名",
      "price": "价格",
      "stock": "库存量",
      "match_score": "匹配/不匹配/存疑",
      "reason": "理由"
    }}
  ]
}}
"""
        answer = dify_client.chat_sync(prompt)
        cleaned = answer.strip()
        if "```json" in cleaned: cleaned = cleaned.split("```json")[1].split("```")[0].strip()
        elif "```" in cleaned: cleaned = cleaned.split("```")[1].split("```")[0].strip()
        
        try:
            parsed_result = json.loads(cleaned)
            if parsed_result.get("matched_offers"):
                # 添加原始查询信息到结果中
                parsed_result["_original_query"] = {
                    "product_name": p_name,
                    "buyer": buyer_id,
                    "amount": b_offer.get('amount', '无'),
                    "price": b_offer.get('price', '无'),
                    "source_indices": b_offer.get('_source_indices', []),
                    "original_messages": b_offer.get('_original_messages', [])
                }
                # 为每个匹配结果添加供应方的原始消息和索引
                for offer in parsed_result.get("matched_offers", []):
                    # 从 candidates 中找到对应的原始数据
                    for cand in candidates:
                        if cand["supplier"] == offer.get("supplier") and cand["product"] == offer.get("product_name"):
                            offer["_source_indices"] = cand.get("_source_indices", [])
                            offer["_original_messages"] = cand.get("_original_messages", [])
                            break
                result_queue.put(parsed_result)
                msg = f"[步骤4] 成功匹配: {p_name} ({buyer_id}) -> {len(parsed_result['matched_offers'])} 项"
                if log_callback: log_callback(msg)
                print(msg)
        except: pass
        task_queue.task_done()

def format_time(seconds):
    if seconds < 60: return f"{int(seconds)}s"
    m, s = divmod(int(seconds), 60)
    h, m = divmod(m, 60)
    if h > 0: return f"{h}h{m}m"
    return f"{m}m{s}s"

def run_match_workflow(num, threads=MAX_THREADS, embed_threads=10, aliyun_key=DEFAULT_ALIYUN_API_KEY, dify_key=DEFAULT_DIFY_API_KEY, db_path=None, top_k=TOP_K, log_callback=None, progress_callback=None, stats_callback=None, model=DEFAULT_CHAT_MODEL, system_prompt=DEFAULT_STEP2_PROMPT, temperature=DEFAULT_CHAT_TEMPERATURE):
    # 支持自定义路径
    if db_path is None:
        db_path = f"chroma_db_{num}"
    sell_file = f"messages{num}_sell.json"
    buy_file = f"messages{num}_buy.json"
    output_file = f"final_matched_{num}.json"

    # Embedding 线程数决定了信号量大小
    if not aliyun_key:
        raise ValueError("LLM API key 为空，请在 llm_config.json 或参数中配置")

    embed_client = EmbeddingClient(aliyun_key, DEFAULT_ALIYUN_BASE_URL, concurrency=embed_threads)
    dify_client = DifyClient(DEFAULT_DIFY_BASE_URL, dify_key or aliyun_key, model=model, system_prompt=system_prompt, temperature=temperature)

    # 在向量化阶段也显示进度
    current_label = "步骤3: 向量嵌入"
    if log_callback: log_callback(f"🔄 正在开始 {current_label}...")
    
    def embed_prog_cb(data):
        if progress_callback:
            progress_callback({
                "phase": current_label,
                "percent": data["percent"],
                "completed": data["completed"],
                "total": data["total"],
                "eta": data["eta"]
            })

    # 显式传递 embed_threads 参数，确保参数对齐
    collection = load_sell_to_chroma(sell_file, db_path, embed_client, threads=embed_threads, log_callback=log_callback, stats_callback=stats_callback, progress_callback=embed_prog_cb)

    with open(buy_file, 'r', encoding='utf-8') as f:
        buy_data = json.load(f)

    task_queue = queue.Queue()
    result_queue = queue.Queue()

    total_offers = 0
    for item in buy_data:
        p_name = item.get("product_name")
        for off in item.get("offers", []):
            # 保留原始消息和来源索引用于后续展示
            task_queue.put({
                "product_name": p_name, 
                "offer": off, 
                "_source_indices": item.get("_source_indices", []),
                "_original_messages": item.get("_original_messages", [])
            })
            total_offers += 1

    current_label = "步骤4: 对单索引"
    if log_callback: log_callback(f"🚀 开始执行 {current_label}...")
    if log_callback: log_callback(f"加载需求任务: {total_offers} 条")
    print(f"加载需求任务: {total_offers} 条")
    worker_threads = []
    for i in range(threads):
        t = threading.Thread(target=match_worker, args=(task_queue, result_queue, collection, embed_client, dify_client, top_k, log_callback), daemon=True)
        t.start()
        worker_threads.append(t)

    start_time = time.time()
    try:
        last_logged = 0
        while task_queue.unfinished_tasks > 0:
            remaining = task_queue.unfinished_tasks
            completed = total_offers - remaining
            percent = (completed/total_offers)*100
            
            elapsed = time.time() - start_time
            if completed > 0:
                rate = completed / elapsed
                eta_secs = remaining / rate
                eta_str = format_time(eta_secs)
            else:
                eta_str = "--"
                
            if progress_callback:
                progress_callback({
                    "phase": current_label,
                    "completed": completed,
                    "total": total_offers,
                    "percent": percent,
                    "eta": eta_str
                })
            # 每处理10条或完成时发送日志到前端 (已禁用，避免 Web 终端冗余)
            # if completed - last_logged >= 10 or completed == total_offers:
            #     msg = f"进度: 已处理 {completed}/{total_offers} ({percent:.1f}%)，剩余 {remaining}，ETA: {eta_str}"
            #     if log_callback:
            #         log_callback(msg)
                if stats_callback:
                    stats_callback({"matched_demands": completed})
                last_logged = completed
            time.sleep(1)
            print(f"进度: 剩余需求 {remaining} / {total_offers} | ETA: {eta_str}")
    except KeyboardInterrupt: pass

    for _ in range(threads): task_queue.put(None)
    for t in worker_threads: t.join(timeout=1)

    final_results = []
    while not result_queue.empty(): final_results.append(result_queue.get())
    with open(output_file, 'w', encoding='utf-8') as f:
        json.dump(final_results, f, ensure_ascii=False, indent=2)
    
    if log_callback: log_callback(f"✅ {current_label} 完成，结果已保存至: {output_file}")
    return output_file

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--num")
    parser.add_argument("--threads", type=int, default=MAX_THREADS)
    parser.add_argument("--model", default=os.environ.get("OPENAI_MODEL", DEFAULT_CHAT_MODEL))
    args = parser.parse_args()
    num = args.num or input("请输入编号: ").strip()
    out = run_match_workflow(num, args.threads, model=args.model)
    print(f"对单完成: {out}")

if __name__ == "__main__":
    main()
