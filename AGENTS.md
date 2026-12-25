# LagScope

本目录是 LagScope 的开发根目录。后续功能、测试、实验、文档和打包均在本项目中完成。根目录 README.md 为唯一项目手册，按职责组织材料。来源和许可见 NOTICE、LICENSE。

- 所有 shell 命令以 rtk 为前缀。Python 导入放在文件顶部，重试使用 tenacity，HTTP 测试使用 responses。未经明确请求不运行 pre-commit、ruff、mypy。
- 业务代码在 lagscope/，入口为 lagscope.cli 和 lagscope.server。vendor/ 内为上游代码与兼容测试。保持依赖与业务边界，改动上游文件须保留署名并说明修改。
- 开发环境用 rtk make setup。使用 Poetry 1.8.5 管理锁文件。修改代码后按影响运行 rtk make test、rtk make test-vendor、rtk make demo 或 rtk make wheel。新增功能须有测试。提交使用 git commit -s --no-verify，不改写历史。
- rtk make audit 复核封存实验和文件摘要。正式证据在 experiments/results/。复跑结果存 .rca/runs/。报告须区分历史实测、当前验证、录制回放和契约替身。保留失败记录，变更策略后重新划分独立测试集。
- 本机不运行模型。故障注入限隔离资源，禁止触碰其他项目或共享进程。实验室推理仅在用户授权范围内使用临时协助和独立目录，只上传白名单代码与可重建合成输入。不得外发真实遥测、凭据或整库。
