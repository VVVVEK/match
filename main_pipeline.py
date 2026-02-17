import os
import sys
from datetime import date, datetime

# 将当前目录加入路径以便 import 模块
current_dir = os.path.dirname(os.path.abspath(__file__))
sys.path.append(current_dir)

# 导入子阶段模块
try:
    import read_save1
    import dify_agent_batch
    import match_workflow
    from llm_local_config import get_llm_settings
except ImportError as e:
    print(f"导入模块失败: {e}")
    sys.exit(1)

# --- 全局统一配置区 ---
_llm = get_llm_settings()
ALIYUN_API_KEY = _llm.get("api_key", "")
DIFY_PHASE2_API_KEY = _llm.get("api_key", "") # 用于分词/分类
DIFY_PHASE3_API_KEY = _llm.get("api_key", "") # 用于对单匹配
DIFY_BASE_URL = _llm.get("base_url", "https://dashscope.aliyuncs.com/compatible-mode/v1")

def run_pipeline():
    print("="*50)
    print("🚀 硬件交易数据分析与对单全自动流水线")
    print("="*50)

    # 1. 集中式参数采集
    num = input("1. 请输入本次任务编号 (如 0205): ").strip()
    if not num: 
        print("错误: 编号不能为空")
        return

    mode = input("2. 请输入聊天类型 (group=群聊, user=个人, both=两者, 回车默认 both): ").strip().lower() or "both"
    
    date_str = input("3. 请输入日期或范围 (YYYY-MM-DD 或 start~end, 回车默认当天): ").strip()
    start_d, end_d = None, None
    if date_str:
        try:
            if "~" in date_str:
                parts = date_str.split("~")
                start_d = datetime.strptime(parts[0].strip(), "%Y-%m-%d").date()
                end_d = datetime.strptime(parts[1].strip(), "%Y-%m-%d").date()
            else:
                start_d = datetime.strptime(date_str, "%Y-%m-%d").date()
                end_d = start_d
        except:
            print("日期格式错误，将使用默认当天。")
            start_d, end_d = date.today(), date.today()
    else:
        start_d, end_d = date.today(), date.today()

    threads = input("4. 请输入并发线程数 (默认 100): ").strip()
    threads = int(threads) if threads.isdigit() else 100

    use_db = 'n'
    db_path = f"chroma_db_{num}"
    if os.path.exists(db_path):
        use_db = input(f"5. 检测到已有向量库 '{db_path}'，是否直接复用？(y/n, 回车默认 y): ").strip().lower() or "y"

    print("\n" + "-"*30)
    print("确认配置:")
    print(f"  - 编号: {num}")
    print(f"  - 类型: {mode}")
    print(f"  - 日期: {start_d} ~ {end_d}")
    print(f"  - 线程: {threads}")
    print(f"  - 复用库: {use_db}")
    print("-"*30 + "\n")

    # --- Step 1: 数据导出 ---
    print(f"\n[Phase 1] 正在从数据库导出原始数据...")
    input_file = f"messages{num}.jsonl"
    try:
        read_save1.export_messages(
            output_path=input_file,
            mode=mode,
            start_date_obj=start_d,
            end_date_obj=end_d
        )
        print(f"✅ Phase 1 完成: {input_file}")
    except Exception as e:
        print(f"❌ Phase 1 失败: {e}")
        return

    # --- Step 2: Agent 分析与去重分类 ---
    print(f"\n[Phase 2] 正在调用 Agent 进行分词分类与去重...")
    try:
        buy_f, sell_f = dify_agent_batch.run_batch_analysis(
            input_file=input_file,
            api_key=DIFY_PHASE2_API_KEY,
            base_url=DIFY_BASE_URL,
            threads=threads
        )
        if buy_f:
            print(f"✅ Phase 2 完成: 已生成 {buy_f} 和 {sell_f}")
        else:
            print("❌ Phase 2 失败: 未能生成分类文件")
            return
    except Exception as e:
        print(f"❌ Phase 2 失败: {e}")
        return

    # --- Step 3: 语义对单匹配 ---
    print(f"\n[Phase 3] 正在执行语义向量检索与对单匹配...")
    try:
        final_file = match_workflow.run_match_workflow(
            num=num,
            threads=threads,
            aliyun_key=ALIYUN_API_KEY,
            dify_key=DIFY_PHASE3_API_KEY,
            use_existing_db=use_db
        )
        print(f"✅ Phase 3 完成: 最终结果已保存至 {final_file}")
    except Exception as e:
        print(f"❌ Phase 3 失败: {e}")
        return

    print("\n" + "="*50)
    print(f"🎉 流水线任务 {num} 执行完毕！")
    print(f"最终产物: {final_file}")
    print("="*50)

if __name__ == "__main__":
    try:
        run_pipeline()
    except KeyboardInterrupt:
        print("\n\n🛑 主流水线已被用户强制中断。")
        os._exit(1)
