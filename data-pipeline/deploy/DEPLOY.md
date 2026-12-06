# 云端轻量部署说明（DEPLOY）

目标设备：腾讯云 Lighthouse，Intel Xeon Platinum 8255C，4 vCPU，约 7.5 GiB 可识别内存，
1.9 GiB Swap，120 GB SSD，Ubuntu 24.04.4 LTS，x86_64，Asia/Shanghai。

架构原则：**本地负责全国数据生产，云端只消费已生成的数据产品。**
云端**不加载** PyTorch / CUDA / Transformers，**不启动**任何全国分类。

> 本轮**未部署真实腾讯云生产服务器**（未经明确授权）。
> 本机无 WSL 发行版、无 Docker，因此真实 Linux 运行验证状态为 **LINUX_NOT_RUN**（见 `LINUX_VERIFICATION.md`）。

---

## 1. 目录规划

```
/opt/rads/app/            应用代码（仓库 data-pipeline 目录）
/opt/rads/venv/           Python 虚拟环境
/opt/rads/releases/<ver>/ 解压后的发布包
/opt/rads/current -> releases/<ver>   原子版本切换软链
/etc/rads/rads.env        环境配置
/var/lib/rads/cache       缓存（受限）
/var/lib/rads/reports     渲染输出
/var/log/rads/            日志
```

## 2. 安装

```bash
sudo apt-get update
sudo apt-get install -y python3-venv python3-pip nginx curl

sudo useradd --system --home /opt/rads --shell /usr/sbin/nologin rads
sudo mkdir -p /opt/rads/{app,releases} /etc/rads /var/lib/rads/{cache,reports} /var/log/rads
sudo chown -R rads:rads /opt/rads /var/lib/rads /var/log/rads

# 应用代码
sudo -u rads git clone --branch feature/data-pipeline \
  https://github.com/Harrison-HXLiu/Resident-Appeal-Analysis-Agent /opt/rads/app
cd /opt/rads/app/data-pipeline

# 虚拟环境与云端依赖（不含 torch/CUDA/transformers）
sudo -u rads python3 -m venv /opt/rads/venv
sudo -u rads /opt/rads/venv/bin/pip install -r deploy/requirements-cloud.txt
```

## 3. 发布包部署

```bash
# 上传发布包（本地构建，体积远小于 3 GB）
sudo -u rads mkdir -p /opt/rads/releases/rads-product-4.2.0-candidate
sudo -u rads tar -xzf rads-product-4.2.0-candidate.tar.gz \
  -C /opt/rads/releases/rads-product-4.2.0-candidate

# 校验
sudo -u rads /opt/rads/app/data-pipeline/deploy/verify_package.sh \
  /opt/rads/releases/rads-product-4.2.0-candidate

# 原子切换
sudo -u rads ln -sfn /opt/rads/releases/rads-product-4.2.0-candidate /opt/rads/current
```

## 4. 配置

```bash
sudo cp /opt/rads/app/data-pipeline/deploy/rads.env.example /etc/rads/rads.env
sudo chown rads:rads /etc/rads/rads.env
sudo chmod 640 /etc/rads/rads.env
```

关键项：

| 变量 | 值 |
|---|---|
| `RADS_RELEASE_ROOT` | `/opt/rads/current` |
| `RADS_DATA_ROOT` | `/opt/rads/current` |
| `RADS_CONFIG_PATH` | `/opt/rads/current/configs/rads_v3.yaml` |
| `RADS_HOST` | `127.0.0.1`（由反向代理终止 TLS） |
| `RADS_WORKERS` | `1` |

## 5. 启动

```bash
sudo cp /opt/rads/app/data-pipeline/deploy/rads-api.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now rads-api
sudo systemctl status rads-api
```

健康检查：

```bash
/opt/rads/app/data-pipeline/deploy/healthcheck.sh http://127.0.0.1:8080
```

## 6. 反向代理

```bash
sudo cp /opt/rads/app/data-pipeline/deploy/nginx-rads.conf /etc/nginx/conf.d/rads.conf
# 在 http {} 中声明限流区
#   limit_req_zone $binary_remote_addr zone=rads_api:10m rate=10r/s;
sudo nginx -t && sudo systemctl reload nginx
```

- 云端服务**不默认**将内部数据 API 暴露至公网；仅代理显式允许的只读路径。
- `/health` 与 `/ready` 仅供探测使用。

## 7. 查询与报告生成

```bash
# 版本与口径
curl -s http://127.0.0.1:8080/api/v1/data/versions

# 全国总览
curl -s http://127.0.0.1:8080/api/v1/statistics/national

# 城市季度列表
curl -s http://127.0.0.1:8080/api/v1/statistics/city/330100/quarters

# 任意符合条件的城市季度简报（按需渲染，不扫描全国数据）
curl -s "http://127.0.0.1:8080/api/v1/reports/city/330100/2025-Q4?format=markdown"

# 事实依据
curl -s http://127.0.0.1:8080/api/v1/reports/city/330100/2025-Q4/fact-pack
```

## 8. 资源与保守配置

| 项目 | 设置 |
|---|---|
| 工作进程 | 1 |
| 内存上限 | `MemoryMax=2G`（`MemoryHigh=1500M`） |
| CPU 配额 | `CPUQuota=300%` |
| 查询线程 | polars 默认；不启动全国扫描 |
| 报告导出并发 | `RADS_MAX_CONCURRENT_EXPORTS=2` |
| 缓存空间 | `/var/lib/rads/cache`，随包大小远小于磁盘 |
| 日志轮转 | 见 §10 |
| 磁盘守卫 | 建议 `systemd` 定时任务检查 `/opt/rads` 与 `/var/lib/rads` 使用率 |

**不依赖 Swap 承担持续业务负载**：内存上限 2 GiB 远低于 7.5 GiB 物理内存。

## 9. 版本切换与回滚

```bash
# 切换到新版本
sudo -u rads ln -sfn /opt/rads/releases/<new> /opt/rads/current
sudo systemctl restart rads-api

# 回滚
sudo -u rads ln -sfn /opt/rads/releases/<previous> /opt/rads/current
sudo systemctl restart rads-api
```

- 切换为**原子软链替换**，不存在中间态。
- 切换后必须执行 `verify_package.sh` 与 `healthcheck.sh`。
- V2 统计产品与 Gate 9/10 产物保留在本地作为回滚版本；云端只服务 V3 发布包。

## 10. 日志管理

```bash
sudo tee /etc/logrotate.d/rads >/dev/null <<'EOF'
/var/log/rads/*.log {
    daily
    rotate 14
    compress
    delaycompress
    missingok
    notifempty
    copytruncate
    su rads rads
}
EOF
```

- 日志**不得**包含居民文本、数据库凭证或 API Key。
- 服务端异常由 `StandardError` 写入 `api.err.log`。

## 11. 备份

```bash
sudo -u rads tar -czf /var/backups/rads-config-$(date +%F).tar.gz /etc/rads /opt/rads/current/RELEASE_MANIFEST.json
```

- 发布包本身可由仓库与构建流程重建，备份重点为**配置与版本清单**。
- **不上传真实居民数据库**；发布包不含居民事实表。

## 12. 权限

| 路径 | 属主 | 权限 |
|---|---|---|
| `/opt/rads/app` | `rads:rads` | 只读运行 |
| `/opt/rads/releases` | `rads:rads` | 只读 |
| `/etc/rads/rads.env` | `rads:rads` | `640` |
| `/var/lib/rads` | `rads:rads` | 读写 |
| `/var/log/rads` | `rads:rads` | 追加写 |

- 服务以非特权用户 `rads` 运行，`NoNewPrivileges=true`，`ProtectSystem=strict`。
