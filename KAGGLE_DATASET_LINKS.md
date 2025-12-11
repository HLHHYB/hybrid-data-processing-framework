# Kaggle 真实数据集下载链接列表

为了方便手动下载，以下列出了项目中使用的所有 Kaggle 真实数据集。
请下载对应的数据集，并将其解压到指定的**本地存放路径**中。

## 1. 结构化数据 (Structured) - CSV/表格

| 规模 | 数据集名称 | 预估大小 | Kaggle 链接 | 本地存放路径 (解压后) |
| :--- | :--- | :--- | :--- | :--- |
| **MB级** | Gun Violence Data | ~35 MB | [点击下载](https://www.kaggle.com/datasets/jameslko/gun-violence-data) | `datasets/structured_mb/` |
| **GB级** | UNSW-NB15 (Network Security) | ~3.7 GB | [点击下载](https://www.kaggle.com/datasets/mrwellsdavid/unsw-nb15) | `datasets/structured_gb/` |
| **几十GB级** | NIH Chest X-rays | ~45 GB | [点击下载](https://www.kaggle.com/datasets/nih-chest-xrays/data) | `datasets/structured_tens_gb/` |

## 2. 半结构化数据 (Semi-Structured) - JSON/XML

| 规模 | 数据集名称 | 预估大小 | Kaggle 链接 | 本地存放路径 (解压后) |
| :--- | :--- | :--- | :--- | :--- |
| **MB级** | arXiv Dataset | ~380 MB | [点击下载](https://www.kaggle.com/datasets/Cornell-University/arxiv) | `datasets/semistructured_mb/` |
| **GB级** | Yelp Dataset | ~4.4 GB | [点击下载](https://www.kaggle.com/datasets/yelp-dataset/yelp-dataset) | `datasets/semistructured_gb/` |
| **几十GB级** | Reddit Comments (May 2015) | ~30 GB | [点击下载](https://www.kaggle.com/datasets/reddit/reddit-comments-may-2015) | `datasets/semistructured_tens_gb/` |

## 3. 非结构化数据 (Unstructured) - 文本/日志

| 规模 | 数据集名称 | 预估大小 | Kaggle 链接 | 本地存放路径 (解压后) |
| :--- | :--- | :--- | :--- | :--- |
| **MB级** | Web Server Access Logs | ~280 MB | [点击下载](https://www.kaggle.com/datasets/eliasdabbas/web-server-access-logs) | `datasets/unstructured_mb/` |
| **GB级** | IMDB Dataset of 50K Movie Reviews | ~2.1 GB | [点击下载](https://www.kaggle.com/datasets/lakshmi25npathi/imdb-dataset-of-50k-movie-reviews) | `datasets/unstructured_gb/` |
| **几十GB级** | English Wikipedia Articles | ~20 GB | [点击下载](https://www.kaggle.com/datasets/jkkphys/english-wikipedia-articles-20170820-sqlite) | `datasets/unstructured_tens_gb/` |

## 操作指南

1. 点击上述链接进入 Kaggle 数据集页面。
2. 点击页面上的 "Download" 按钮下载压缩包 (通常是 .zip)。
3. 在项目根目录下创建对应的文件夹（如果不存在）：
   ```bash
   mkdir -p datasets/structured_mb
   mkdir -p datasets/structured_gb
   mkdir -p datasets/structured_tens_gb
   mkdir -p datasets/semistructured_mb
   mkdir -p datasets/semistructured_gb
   mkdir -p datasets/semistructured_tens_gb
   mkdir -p datasets/unstructured_mb
   mkdir -p datasets/unstructured_gb
   mkdir -p datasets/unstructured_tens_gb
   ```
4. 将下载的 zip 文件解压到对应的目录中。
   - 例如：将 `gun-violence-data.zip` 解压到 `datasets/structured_mb/`，确保里面能看到 `.csv` 文件。

完成上述步骤后，再次运行 `./start.sh` 选择 "12. 📊 运行批量测试并生成论文报告" 即可使用这些数据进行测试。
