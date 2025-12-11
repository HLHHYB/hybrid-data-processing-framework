# 数据集说明

本项目的数据集文件**不包含在 Git 仓库中**，因为它们文件较大。

## 如何获取数据集

### 方式 1: 使用自动下载脚本（推荐）

项目提供了自动下载脚本来获取 Kaggle 数据集：

```bash
# 下载真实的 Kaggle 数据集
./scripts/download_real_kaggle_data.sh
```

**前置要求：**
1. 安装 Kaggle CLI: `pip install kaggle`
2. 配置 Kaggle API 密钥（参考主 README.md）

### 方式 2: 手动下载

你可以从以下来源手动下载数据集：

- **Kaggle**: 参考 `KAGGLE_DATASET_LINKS.md` 文件中列出的数据集
- **其他来源**: 项目支持标准的 CSV 和 JSON 格式

下载后，将文件放置在相应的目录中：
- `downloads/` - 原始下载的数据
- `structured_mb/` - 小型结构化数据（MB级）
- `structured_gb/` - 大型结构化数据（GB级）
- `semi_structured_mb/` - 小型半结构化数据
- `semi_structured_gb/` - 大型半结构化数据
- `unstructured_mb/` - 小型非结构化数据
- `unstructured_gb/` - 大型非结构化数据

### 方式 3: 使用测试数据

项目也可以使用较小的测试数据集运行，参考文档中的快速开始指南。

## 目录结构

```
datasets/
├── downloads/           # 原始下载文件
├── processed/          # 处理后的输出
├── structured_mb/      # 结构化数据（MB级）
├── structured_gb/      # 结构化数据（GB级）
├── semi_structured_mb/ # 半结构化数据（MB级）
├── semi_structured_gb/ # 半结构化数据（GB级）
├── unstructured_mb/    # 非结构化数据（MB级）
└── unstructured_gb/    # 非结构化数据（GB级）
```

## 注意事项

- 确保有足够的磁盘空间（建议至少 10GB）
- 大型数据集下载可能需要较长时间
- 如果使用 Kaggle 数据，需要同意数据集的使用条款

## 更多信息

详细的数据集配置和使用说明，请参考：
- `KAGGLE_REAL_DATA_GUIDE.md` - Kaggle 数据使用指南
- `KAGGLE_DATASET_LINKS.md` - 数据集链接列表
- 主 `README.md` - 项目总览和快速开始

