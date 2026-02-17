import json
from urllib import request as urlrequest
from urllib.error import HTTPError

# --- 调试配置 ---
DIFY_API_KEY = "app-LzDhF9rqOdPBgcNS54YNgLTo"
DIFY_BASE_URL = "http://localhost/v1"

def debug_chat_streaming(query: str):
    print(f"正在以 Streaming 模式测试 Dify API...")
    
    endpoint = f"{DIFY_BASE_URL.rstrip('/')}/chat-messages"
    
    # 改为 streaming 模式
    payload = {
        "inputs": {},
        "query": query,
        "response_mode": "streaming",
        "conversation_id": "",
        "user": "debug-user"
    }
    
    data = json.dumps(payload).encode("utf-8")
    req = urlrequest.Request(
        url=endpoint,
        data=data,
        headers={
            "Authorization": f"Bearer {DIFY_API_KEY}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    
    full_answer = []
    try:
        with urlrequest.urlopen(req, timeout=30) as resp:
            for raw in resp:
                line = raw.decode("utf-8", errors="ignore").rstrip("\n")
                if not line or not line.startswith("data:"):
                    continue
                content = line[5:].strip()
                if content == "[DONE]":
                    break
                try:
                    evt = json.loads(content)
                    # Agent 模式下内容通常在 'answer' 字段
                    if "answer" in evt:
                        full_answer.append(evt["answer"])
                    if evt.get("event") in {"message_end", "workflow_finished"}:
                        break
                except:
                    continue
                    
        final_text = "".join(full_answer)
        print("\n✅ 调用成功！")
        print("完整响应内容:")
        print(final_text)
        
    except HTTPError as e:
        print(f"\n❌ HTTP 错误: {e.code} {e.reason}")
        error_body = e.read().decode("utf-8")
        print(error_body)
    except Exception as e:
        print(f"\n❌ 其他错误: {e}")

if __name__ == "__main__":
    test_query = "你好，请回复'测试通过'"
    debug_chat_streaming(test_query)
