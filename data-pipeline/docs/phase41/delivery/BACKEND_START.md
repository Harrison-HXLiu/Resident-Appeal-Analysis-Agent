# 后端启动

```bash
cd "E:\居民政治诉求分析AGENT"
PYTHONNOUSERSITE=1 "D:\Anaconda_envs\PulseWeave\python.exe" -s -X utf8 \
  02_ACTIVE/phase41_semantic_quality/tools/gate10_backend_api.py selfcheck

PYTHONNOUSERSITE=1 "D:\Anaconda_envs\PulseWeave\python.exe" -s -X utf8 \
  02_ACTIVE/phase41_semantic_quality/tools/gate10_backend_api.py serve --port 8765
```

单次调用：

```bash
... gate10_backend_api.py call national_statistics
... gate10_backend_api.py call city_topics --params '{"city_id":"320500","level":"l2","top_n":10}'
```

默认只监听 `127.0.0.1`；不对公网开放。
