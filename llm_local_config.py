import json
import os
from copy import deepcopy

try:
    import yaml
except Exception:
    yaml = None


CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
LLM_CONFIG_PATH = os.path.join(CURRENT_DIR, "llm_config.json")

DEFAULT_CONFIG = {
    "llm": {
        "model": "qwen3-235b-a22b-instruct-2507",
        "api_key": "",
        "base_url": "https://dashscope.aliyuncs.com/compatible-mode/v1",
        "temperature": 0.2,
    },
    "prompts": {
        "step1": "",
        "step2": "",
    },
}


def _load_json(path: str):
    if not os.path.exists(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _extract_prompt_from_yaml(filename: str) -> str:
    if yaml is None:
        return ""
    yml_path = os.path.join(CURRENT_DIR, filename)
    if not os.path.exists(yml_path):
        return ""
    try:
        with open(yml_path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
        return str((data or {}).get("model_config", {}).get("pre_prompt", "") or "")
    except Exception:
        return ""


def load_llm_config() -> dict:
    config = deepcopy(DEFAULT_CONFIG)
    local = _load_json(LLM_CONFIG_PATH)

    if isinstance(local, dict):
        llm = local.get("llm", {})
        if isinstance(llm, dict):
            for key in ("model", "api_key", "base_url", "temperature"):
                value = llm.get(key)
                if value not in (None, ""):
                    config["llm"][key] = value

        prompts = local.get("prompts", {})
        if isinstance(prompts, dict):
            for key in ("step1", "step2"):
                value = prompts.get(key)
                if isinstance(value, str) and value.strip():
                    config["prompts"][key] = value

    if not config["prompts"]["step1"]:
        config["prompts"]["step1"] = _extract_prompt_from_yaml("step1.yml")
    if not config["prompts"]["step2"]:
        config["prompts"]["step2"] = _extract_prompt_from_yaml("step2.yml")

    return config


def get_llm_settings() -> dict:
    return load_llm_config().get("llm", {})


def get_prompt(step_name: str) -> str:
    return load_llm_config().get("prompts", {}).get(step_name, "")

