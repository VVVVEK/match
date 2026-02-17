
import psycopg2
from psycopg2 import sql
import json

DSN = "postgresql://postgres:cfzs123@192.168.1.4:5432/chat_records_pg"

def debug_db():
    print(f"正在连接数据库: {DSN}...")
    try:
        conn = psycopg2.connect(DSN, connect_timeout=5)
        cur = conn.cursor()
        print("连接成功!\n")

        # 0. 获取所有数据库
        print("--- 0. 数据库列表 ---")
        cur.execute("SELECT datname FROM pg_database WHERE datistemplate = false;")
        dbs = [r[0] for r in cur.fetchall()]
        print(f"发现数据库: {dbs}\n")

        # 1. 获取所有 Schema
        print("--- 1. 用户 Schema 列表 ---")
        cur.execute("""
            SELECT schema_name 
            FROM information_schema.schemata 
            WHERE schema_name NOT IN ('information_schema', 'pg_catalog')
            AND schema_name NOT LIKE 'pg_toast%'
            AND schema_name NOT LIKE 'pg_temp%';
        """)
        schemas = [r[0] for r in cur.fetchall()]
        print(f"发现 Schema: {schemas}\n")

        # 2. 遍历 Schema 获取表结构
        for schema in schemas:
            print(f"=== 正在扫描 Schema: {schema} ===")
            cur.execute("""
                SELECT table_name 
                FROM information_schema.tables 
                WHERE table_schema = %s 
                AND table_type = 'BASE TABLE';
            """, (schema,))
            tables = [r[0] for r in cur.fetchall()]
            print(f"发现表: {tables}")

            for table in tables:
                print(f"\n  [表: {table}]")
                # 获取字段
                cur.execute("""
                    SELECT column_name, data_type, is_nullable
                    FROM information_schema.columns 
                    WHERE table_schema = %s AND table_name = %s
                    ORDER BY ordinal_position;
                """, (schema, table))
                columns = cur.fetchall()
                for col in columns:
                    print(f"    - {col[0]}: {col[1]} (Nullable: {col[2]})")

                # 如果表名看起来像聊天记录，采样数据
                keywords = ['chat', 'msg', 'message', 'record', 'room', 'content']
                if any(kw in table.lower() for kw in keywords):
                    print(f"    >>> 关键表探测：正在尝试采样数据...")
                    try:
                        cur.execute(sql.SQL("SELECT * FROM {}.{} LIMIT 5").format(
                            sql.Identifier(schema), sql.Identifier(table)
                        ))
                        rows = cur.fetchall()
                        colnames = [desc[0] for desc in cur.description]
                        if rows:
                            for i, row in enumerate(rows):
                                print(f"      示例 {i+1}:")
                                for j, val in enumerate(row):
                                    # 截断超长字符串
                                    display_val = str(val)[:100] + "..." if isinstance(val, str) and len(str(val)) > 100 else val
                                    print(f"        {colnames[j]}: {display_val}")
                        else:
                            print("      (表为空)")
                    except Exception as te:
                        print(f"      无法采样数据: {te}")

        cur.close()
        conn.close()
    except Exception as e:
        print(f"错误: {e}")

if __name__ == "__main__":
    debug_db()
