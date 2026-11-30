import sys, os
import logging
import hashlib
from pathlib import Path


# Keep the process-wide engine and its import path intact across page resets.
_DATABASE_MODULE_PATH = frozenset({
    "src",
    "src.shared_kernel",
    "src.shared_kernel.infrastructure",
    "src.shared_kernel.infrastructure.db_handler",
})


def deep_reload_modules(root_package_names=("src", "app", "inline_domain", "yield_domain", "shared_kernel")):
    """
    强制热重载指定包名下的报表模块，保留进程级数据库连接管理器。
    允许传入元组，覆盖 sys.modules 中可能出现的所有顶层包名。
    """
    unloaded_count = 0  # 用于统计被卸载模块的数量
    
    # 遍历当前内存中已加载的所有模块
    for module_name in list(sys.modules.keys()):
        if module_name in _DATABASE_MODULE_PATH:
            continue
        # 1. 匹配所有可能的核心包名前缀
        # 2. 排除 app.pages，因为 Streamlit 原生会管理页面级的热更
        if not module_name.startswith(root_package_names) or "app.pages" in module_name:
            continue
        module = sys.modules.pop(module_name, None)
        if module is None:
            continue
        unloaded_count += 1

        # A retained package can still expose an evicted child via from-import.
        parent_name, _, child_name = module_name.rpartition(".")
        if parent_name in _DATABASE_MODULE_PATH:
            parent = sys.modules.get(parent_name)
            if parent is not None and vars(parent).get(child_name) is module:
                vars(parent).pop(child_name, None)
            
    if unloaded_count > 0:
        logging.info(f"🔥 [Hot Reload] 已强制卸载 {unloaded_count} 个后端模块，下次 import 将读取最新代码。")


# 可跟踪的文件扩展名：代码 + 配置文件 + 资源文件
_TRACKED_EXTENSIONS = {".py", ".yaml", ".yml", ".xlsx", ".xls", ".csv"}


def get_project_revision(project_root: Path) -> str:
    """
    [V3.0 企业级] 计算项目完整指纹，用于 composite_key 缓存失效感知。
    
    覆盖范围：
      - 代码:  src/ 和 app/ 下的 .py
      - 配置:  config/ 下的 .yaml
      - 资源:  resources/ 下的 .xlsx / .csv
      
    当任一文件的 mtime 变更时，指纹变化 → composite_key 变化
    → 新 Session 的 @st.cache_data 自动 miss → 重新计算
    """
    hash_md5 = hashlib.md5()
    
    # 监控 src (代码), app (前端代码/组件), config (YAML配置), resources (Excel基线等)
    target_dirs = [
        project_root / "src",
        project_root / "app",
        project_root / "config",
        project_root / "resources",
    ]
    
    for target_path in target_dirs:
        if not target_path.exists():
            continue
        
        # 深度遍历目录下所有受跟踪的文件
        for root, _, files in os.walk(target_path):
            for file in sorted(files):  # 排序保证哈希顺序一致
                if any(file.endswith(ext) for ext in _TRACKED_EXTENSIONS):
                    file_path = os.path.join(root, file)
                    mtime = os.path.getmtime(file_path)
                    hash_md5.update(f"{file}_{mtime}".encode('utf-8'))
                    
    return hash_md5.hexdigest()
