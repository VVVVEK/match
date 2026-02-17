import os
import sys
import json
import csv
from urllib import request, error
DEFAULT_API_KEY = 'app-aTePy1bFxgcH8VKDLLmRcHD7'

def read_needs_from_analyze(filename: str) -> list:
    base_dir = os.path.dirname(os.path.abspath(__file__))
    path = os.path.join(base_dir, filename) if not os.path.isabs(filename) else filename
    items = []
    with open(path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)

        def _norm_key(s: str) -> str:
            if not isinstance(s, str):
                s = str(s)
            return s.replace('\ufeff', '').strip().lower().replace('\t', '').replace(' ', '')

        def _get_row_value(row: dict, key: str) -> str:
            val = row.get(key)
            if val is not None:
                return str(val).strip()
            nk = _norm_key(key)
            for rk, rv in row.items():
                if _norm_key(rk) == nk:
                    return str(rv).strip()
            return ''

        for row in reader:
            raw = _get_row_value(row, 'need')
            sid = _get_row_value(row, 'sender_id')
            src = _get_row_value(row, 'source')
            if not raw:
                continue
            try:
                val = json.loads(raw)
            except Exception:
                val = raw
            if isinstance(val, list):
                for item in val:
                    if isinstance(item, str) and item.strip():
                        items.append({'need': item.strip(), 'sender_id': sid, 'source': src})
            elif isinstance(val, str) and val.strip():
                items.append({'need': val.strip(), 'sender_id': sid, 'source': src})
    return items

def run_workflow(base_url: str, api_key: str, user: str, inputs: dict) -> tuple:
    url = base_url.rstrip('/') + '/workflows/run'
    payload = {
        "inputs": inputs,
        "response_mode": "blocking",
        "user": user,
    }
    data = json.dumps(payload).encode('utf-8')
    headers = {
        'Authorization': 'Bearer ' + api_key,
        'Content-Type': 'application/json',
    }
    req = request.Request(url, data=data, headers=headers, method='POST')
    try:
        with request.urlopen(req) as resp:
            status = resp.getcode()
            body = resp.read().decode('utf-8', errors='replace')
            return status, body
    except error.HTTPError as e:
        body = e.read().decode('utf-8', errors='replace')
        return e.code, body
    except error.URLError as e:
        return 0, str(e.reason)

if __name__ == '__main__':
    try:
        num = input('请输入输出 CSV 编号，例如 1 表示 analyze1.csv：').strip()
    except Exception:
        num = ''
    analyze_name = f"analyze{num}.csv" if num.isdigit() else 'analyze.csv'
    needs = read_needs_from_analyze(analyze_name)
    print('已提取 need 条目数量：', len(needs))
    base_url = 'http://localhost/v1'
    api_key = DEFAULT_API_KEY
    user = 'abc-123'
    def _looks_like_json_text(s: str) -> bool:
        if not isinstance(s, str):
            return False
        t = s.strip()
        return (t.startswith('{') and t.endswith('}')) or (t.startswith('[') and t.endswith(']'))

    def _parse_json_text(s: str):
        t = s.strip()
        if t.startswith('```') and t.endswith('```'):
            parts = t.split('\n', 1)
            t = parts[1] if len(parts) > 1 else t
            t = t.strip('`')
        if _looks_like_json_text(t):
            try:
                return json.loads(t)
            except Exception:
                return None
        i = t.find('{')
        j = t.rfind('}')
        if i != -1 and j != -1 and j > i:
            sub = t[i:j+1]
            try:
                return json.loads(sub)
            except Exception:
                return None
        i = t.find('[')
        j = t.rfind(']')
        if i != -1 and j != -1 and j > i:
            sub = t[i:j+1]
            try:
                return json.loads(sub)
            except Exception:
                return None
        return None

    def _find_first_matches_list(obj):
        if isinstance(obj, dict):
            val = obj.get('matches')
            if isinstance(val, list):
                return val
            for v in obj.values():
                res = _find_first_matches_list(v)
                if res is not None:
                    return res
        elif isinstance(obj, list):
            for it in obj:
                res = _find_first_matches_list(it)
                if res is not None:
                    return res
        elif isinstance(obj, str):
            parsed = _parse_json_text(obj)
            if parsed is not None:
                return _find_first_matches_list(parsed)
        return None

    for i, item in enumerate(needs, start=1):
        need_text = item.get('need') or ''
        sender_id = item.get('sender_id') or ''
        source = item.get('source') or ''
        status, body = run_workflow(base_url, api_key, user, {"need": need_text})
        print('序号：', i)
        print('need：', need_text[:200])
        if status != 200:
            print('HTTP 状态：', status)
        try:
            parsed = json.loads(body)
        except Exception:
            parsed = body
        obj = parsed if isinstance(parsed, dict) else _parse_json_text(str(parsed))
        matches_list = _find_first_matches_list(obj) if isinstance(obj, (dict, list)) else None
        matched_suppliers = []
        seen = {}
        if isinstance(matches_list, list):
            for m in matches_list:
                if not isinstance(m, dict):
                    continue
                supplier = m.get('supplier')
                if isinstance(supplier, str):
                    ps = _parse_json_text(supplier)
                    if isinstance(ps, dict):
                        supplier = ps
                matched_models = m.get('matched_models')
                if isinstance(matched_models, str):
                    pm = _parse_json_text(matched_models)
                    if isinstance(pm, list):
                        matched_models = pm
                if supplier is None:
                    supplier = {}
                if matched_models is None:
                    matched_models = []
                key = json.dumps(supplier, ensure_ascii=False, sort_keys=True)
                if key in seen:
                    idx = seen[key]
                    existing = matched_suppliers[idx]
                    existing_models = existing.get('matched_models') or []
                    existing['matched_models'] = existing_models + matched_models
                else:
                    seen[key] = len(matched_suppliers)
                    matched_suppliers.append({
                        'supplier': supplier,
                        'matched_models': matched_models,
                    })
        if len(matched_suppliers) == 0:
            continue
        final_out = {
            'matches': [
                {
                    'demander': {'sender_id': sender_id, 'source': source},
                    'matched_suppliers': matched_suppliers,
                }
            ]
        }
        print(json.dumps(final_out, ensure_ascii=False))
        


