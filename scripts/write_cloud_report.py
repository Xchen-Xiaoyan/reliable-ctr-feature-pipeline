"""Write a Chinese progress report only from verified, measured cloud evidence."""
import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.common import read_json

p = argparse.ArgumentParser()
p.add_argument("--input", default="artifacts/cloud_export.json")
p.add_argument("--output", default="docs/cloud_benchmark_results_cn.md")
args = p.parse_args()
evidence = read_json(args.input)
s = evidence["analytical_summary"]
v = evidence["comparison"]
io = evidence["io_metrics"]
catalog = read_json("artifacts/source_summary.json")
if not v["passed"] or not evidence["cleanup_verified"]:
    raise ValueError("Require passed independent counts and verified resource cleanup before reporting success")
if catalog["revision"] != s["source_revision"]:
    raise ValueError("Forecast catalog differs from the measured source revision")
factor = catalog["compressed_source_bytes"] / s["declared_compressed_input_bytes"]
forecast_hours = s["elapsed_seconds"] * factor / 3600
attempts = len(evidence["resource_attempts"])
text = f"""# 完整一天的云端基准测试

这是一项阶段性结果：已验证一个完整来源日，全部 24 天仍待执行。当前结果与先前 378 万行的本地开发实验分开报告。

## 实际完成的规模

| 指标 | 实测结果 |
|---|---:|
| 来源分区日期 | {s['day']} |
| 来源文件数 | {s['source_file_count']:,} |
| 曝光数 | {v['impressions']:,} |
| 点击标签为 1 的记录数 | {v['clicks']:,} |
| 已发布样本中的点击比例 | {v['clicks']/v['impressions']:.5%} |
| 来源文件压缩体积 | {s['declared_compressed_input_bytes']:,} bytes |
| Spark 分析作业耗时 | {s['elapsed_seconds']:.2f} 秒 |
| Spark 任务累计输入读取量 | {io['input_bytes']:,} bytes |
| 实际执行任务的 executor ID | {', '.join(io['executor_ids'])} |
| Spark 版本 | {s['spark_version']} |

任务输入读取量包含重复扫描及重试，不能解释为独立数据量或网络账单流量。点击比例来自发布方经过不同正负采样率处理的样本，不能当成真实广告点击率。

## 正确性证据

Spark 从全部来源 Parquet 计算曝光与点击数。独立核对程序通过 PyArrow 解码每个文件的原始 label 列，再用 DuckDB SQL 计算同样两个数。两种结果完全一致，覆盖全部 {v['file_count']} 个文件；独立核对没有读取 Spark 的最终聚合结果。

全量日 EDA 包含缺失计数、类别近似基数与数值近似分位数。复杂查询输出包括按日统计，以及选择的类别特征值聚合。历史流回放、Atlas serving 和模型验证目前仍以已标注的开发数据实验为依据，尚不能把完整日批处理结果算成全量流式或模型评估完成。

## 资源与成本边界

本次共保留 {attempts} 个资源轮次的记录，包含失败调试轮次。成功运行的协调节点为 n2-standard-4，两台计算工作节点为 n2-standard-2。失败轮次经历了配置文件定位问题、可能的驱动内存压力，以及旧 SDK 不支持 auto 校验参数的问题；对应日志和资源时间已保留。

最终源校验使用 SHA-256，传输校验显式使用兼容的 MD5，上传缓冲限制为 8 MiB，并发任务会取消尚未开始的失败后续任务。协调节点内存增加和轻量导入方式属于本轮工程调整。

已通过 API 核对，临时集群和同名前缀的虚拟机均已清理。源数据仍保留在专用私有 bucket，供后续完整 24 天处理复用。账号保持免费试用；最终额度消耗/账单金额需要等待 Google Cloud Billing 延迟更新，当前不编造成本数字。

## 对完整项目的含义

官方清单的全部压缩体积为 {catalog['compressed_source_bytes']:,} bytes，约为本日的 {factor:.2f} 倍。若仅按本轮数据体积和同样查询流程线性外推，分析作业约需 {forecast_hours:.2f} 小时；这不包含其他日期的导入、集群启动、额外回放、建模、重试或数据分布变化。它是资源规划的粗估，不是完成时间承诺。

下一步需要：执行并验证全部 24 天；统一批处理、流式历史特征、模型与 serving 的特征配置；完成全量历史回放与恢复测试；确定最终训练规模并评估；整理 check-in slides、完整报告和演示录像。

证据文件：`artifacts/cloud_export.json`。该报告由脚本从已验证结果生成，不能替代完整 24 天的完成证据。
"""
destination = Path(args.output)
destination.parent.mkdir(parents=True, exist_ok=True)
destination.write_text(text, encoding="utf-8")
print(destination)
