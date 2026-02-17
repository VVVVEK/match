import sys
import os
import json
import subprocess

# 配置保存路径
CONFIG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "client_config.json")

def load_config():
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except: pass
    return {"history": [], "last_url": "http://localhost:8000"}

def save_config(config):
    with open(CONFIG_FILE, "w", encoding="utf-8") as f:
        json.dump(config, f, ensure_ascii=False, indent=2)

launcher_html = """
<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <script src="https://cdn.tailwindcss.com"></script>
    <style>
        body { background: #f8fafc; font-family: sans-serif; user-select: none; }
        .card { background: white; border-radius: 12px; box-shadow: 0 4px 6px -1px rgb(0 0 0 / 0.1); }
        .btn { transition: all 0.2s; cursor: pointer; }
        .btn:active { transform: scale(0.98); }
        .history-item:hover { background: #f1f5f9; }
    </style>
</head>
<body class="p-6 h-screen flex flex-col">
    <div class="mb-6">
        <h1 class="text-xl font-bold text-slate-800 flex items-center gap-2">
            <span class="w-8 h-8 bg-teal-600 rounded-lg flex items-center justify-center text-white text-sm">掛</span>
            对单悬浮器
        </h1>
        <p class="text-xs text-slate-400 mt-1">请输入局域网服务器地址进行连接</p>
    </div>

    <div class="card p-4 mb-4">
        <label class="block text-[10px] font-bold text-slate-400 uppercase tracking-wider mb-2">服务器地址</label>
        <div class="flex gap-2">
            <input type="text" id="url-input" class="flex-1 border border-slate-200 rounded-lg px-3 py-2 text-sm outline-none focus:border-teal-500" placeholder="http://192.168.x.x:8000">
            <button id="connect-btn" class="btn bg-teal-600 text-white px-4 py-2 rounded-lg text-sm font-bold hover:bg-teal-700">连接</button>
        </div>
    </div>

    <div class="flex-1 flex flex-col min-h-0">
        <div class="flex justify-between items-center mb-2">
            <label class="text-[10px] font-bold text-slate-400 uppercase tracking-wider">历史连接</label>
            <button id="clear-btn" class="text-[10px] text-slate-300 hover:text-red-400">清空记录</button>
        </div>
        <div id="history-list" class="flex-1 overflow-y-auto space-y-1 pr-1">
            <!-- 历史列表 -->
        </div>
    </div>

    <script>
        const input = document.getElementById('url-input');
        const connectBtn = document.getElementById('connect-btn');
        const historyList = document.getElementById('history-list');
        const clearBtn = document.getElementById('clear-btn');

        function updateUI(config) {
            input.value = config.last_url || '';
            historyList.innerHTML = config.history.map(url => `
                <div class="history-item p-3 border border-slate-100 rounded-lg text-xs text-slate-600 cursor-pointer flex justify-between items-center group" onclick="connect('${url}')">
                    <span class="truncate">${url}</span>
                    <span class="text-teal-500 opacity-0 group-hover:opacity-100 font-bold">连接 &raquo;</span>
                </div>
            `).join('') || '<div class="text-center py-8 text-slate-300 text-xs italic">暂无历史记录</div>';
        }

        async function connect(targetUrl) {
            const url = targetUrl || input.value.trim();
            if (!url) return;
            // 通过 Python 接口进行真实连接
            window.pywebview.api.connect(url);
        }

        connectBtn.onclick = () => connect();
        input.onkeydown = (e) => { if(e.key === 'Enter') connect(); };
        clearBtn.onclick = () => window.pywebview.api.clear_history();

        // 接收 Python 初始数据
        window.addEventListener('pywebviewready', () => {
            window.pywebview.api.init().then(updateUI);
        });
    </script>
</body>
</html>
"""

# 全局窗口引用，避免存入 Api 类引发递归序列化错误
_launcher = None

class Api:
    def __init__(self):
        self.config = load_config()

    def init(self):
        return self.config

    def clear_history(self):
        self.config["history"] = []
        save_config(self.config)
        return self.config

    def connect(self, url):
        import webview
        global _launcher
        if not url.startswith("http"):
            url = "http://" + url
        
        # 记录地址
        self.config["last_url"] = url
        if url not in self.config["history"]:
            self.config["history"].insert(0, url)
            self.config["history"] = self.config["history"][:10]
        save_config(self.config)

        full_url = url + ("&" if "?" in url else "?") + "client_mode=true"
        print(f"📌 正在启动置顶悬浮窗: {full_url}")

        # 创建主功能窗口
        webview.create_window(
            title='找货悬浮窗',
            url=full_url,
            width=280,
            height=600,
            on_top=True,
            resizable=True
        )
        
        # 销毁启动器窗口
        if _launcher:
            _launcher.destroy()

def main():
    global _launcher
    try:
        import webview
    except ImportError:
        print("📦 正在安装核心组件 (pywebview)...")
        subprocess.check_call([sys.executable, "-m", "pip", "install", "pywebview"])
        import webview

    api = Api()
    _launcher = webview.create_window(
        title='对单客户端启动器',
        html=launcher_html,
        width=400,
        height=500,
        resizable=False,
        js_api=api
    )
    
    webview.start()

if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"❌ 启动失败: {e}")
        input("按回车键退出...")
