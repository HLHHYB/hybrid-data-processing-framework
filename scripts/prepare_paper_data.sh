#!/bin/bash

# 设置 Kaggle CLI 路径
export PATH=$PATH:/Users/hlhhyb/Library/Python/3.9/bin

echo "========================================================================"
echo "📥 准备论文测试数据 (自动下载 MB 和 GB 级数据)"
echo "========================================================================"

# 确保目录存在
mkdir -p datasets/structured_mb
mkdir -p datasets/structured_gb
mkdir -p datasets/structured_tens_gb
mkdir -p datasets/semi_structured_mb
mkdir -p datasets/semi_structured_gb
mkdir -p datasets/semi_structured_tens_gb
mkdir -p datasets/unstructured_mb
mkdir -p datasets/unstructured_gb
mkdir -p datasets/unstructured_tens_gb

download_if_missing() {
    local type=$1
    local size=$2
    local dataset=$3
    local target_dir="datasets/${type}_${size}"
    local check_file=$4
    
    if [ -f "$target_dir/$check_file" ]; then
        echo "✅ [${type}/${size}] 数据集已存在: $dataset"
    else
        echo "⬇️  [${type}/${size}] 正在下载: $dataset ..."
        kaggle datasets download -d $dataset -p $target_dir --unzip
        if [ $? -eq 0 ]; then
            echo "✅ 下载完成"
        else
            echo "❌ 下载失败"
        fi
    fi
}

# 1. 结构化数据
download_if_missing "structured" "mb" "jameslko/gun-violence-data" "gun-violence-data_01-2013_03-2018.csv"
download_if_missing "structured" "gb" "mrwellsdavid/unsw-nb15" "UNSW-NB15_1.csv"

# 2. 半结构化数据
download_if_missing "semi_structured" "mb" "Cornell-University/arxiv" "arxiv-metadata-oai-snapshot.json"
download_if_missing "semi_structured" "gb" "yelp-dataset/yelp-dataset" "yelp_academic_dataset_review.json"

# 3. 非结构化数据
download_if_missing "unstructured" "mb" "eliasdabbas/web-server-access-logs" "access.log"
download_if_missing "unstructured" "gb" "lakshmi25npathi/imdb-dataset-of-50k-movie-reviews" "IMDB Dataset.csv"

echo "========================================================================"
echo "✅ 数据准备完成 (TensGB 数据将在测试中通过模拟模式处理)"
echo "========================================================================"
