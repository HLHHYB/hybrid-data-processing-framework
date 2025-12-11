#!/bin/bash

# ========================================================================
# 下载真实 Kaggle 数据集脚本
# ========================================================================

set -e

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
NC='\033[0m'

# 添加用户 bin 目录到 PATH
export PATH="$HOME/Library/Python/3.9/bin:$PATH"

# 数据目录
KAGGLE_DATA_DIR="datasets"
KAGGLE_CONFIG_DIR="$HOME/.kaggle"

echo -e "${CYAN}========================================================================"
echo "  📥 Kaggle 真实数据集下载工具"
echo -e "========================================================================${NC}"
echo

# 检查并设置 Kaggle API 凭据
setup_kaggle_credentials() {
    if [ ! -d "$KAGGLE_CONFIG_DIR" ]; then
        echo -e "${YELLOW}创建 Kaggle 配置目录...${NC}"
        mkdir -p "$KAGGLE_CONFIG_DIR"
    fi
    
    if [ -f "kaggle.json" ]; then
        echo -e "${GREEN}✓ 发现 kaggle.json，正在配置...${NC}"
        cp kaggle.json "$KAGGLE_CONFIG_DIR/"
        chmod 600 "$KAGGLE_CONFIG_DIR/kaggle.json"
        echo -e "${GREEN}✓ Kaggle API 凭据已配置${NC}"
    elif [ ! -f "$KAGGLE_CONFIG_DIR/kaggle.json" ]; then
        echo -e "${RED}❌ 未找到 Kaggle API 凭据！${NC}"
        echo
        echo "请按以下步骤操作:"
        echo "  1. 访问 https://www.kaggle.com/settings/account"
        echo "  2. 点击 'Create New API Token'"
        echo "  3. 下载 kaggle.json 文件"
        echo "  4. 将文件放置在项目根目录"
        echo
        exit 1
    fi
}

# 安装 Kaggle CLI
install_kaggle_cli() {
    if ! command -v kaggle &> /dev/null; then
        echo -e "${YELLOW}正在安装 Kaggle CLI...${NC}"
        pip3 install --user kaggle || pip install --user kaggle
        echo -e "${GREEN}✓ Kaggle CLI 安装完成${NC}"
    else
        echo -e "${GREEN}✓ Kaggle CLI 已安装${NC}"
    fi
}

# 下载数据集的函数
download_dataset() {
    local dataset_name=$1
    local target_dir=$2
    local description=$3
    
    echo
    echo -e "${BLUE}────────────────────────────────────────────────────────────────────────${NC}"
    echo -e "${CYAN}📦 $description${NC}"
    echo -e "${BLUE}────────────────────────────────────────────────────────────────────────${NC}"
    echo "   数据集: $dataset_name"
    echo "   目标目录: $target_dir"
    
    if [ -d "$target_dir" ] && [ "$(ls -A $target_dir 2>/dev/null)" ]; then
        echo -e "   ${GREEN}✓ 数据集已存在，跳过下载${NC}"
        return 0
    fi
    
    mkdir -p "$target_dir"
    
    echo "   ⏳ 开始下载..."
    if kaggle datasets download -d "$dataset_name" -p "$target_dir" --unzip; then
        echo -e "   ${GREEN}✓ 下载完成${NC}"
    else
        echo -e "   ${RED}✗ 下载失败${NC}"
        return 1
    fi
}

# 主函数
main() {
    echo "初始化下载环境..."
    echo
    
    setup_kaggle_credentials
    install_kaggle_cli
    
    echo
    echo -e "${CYAN}========================================================================${NC}"
    echo -e "${CYAN}  开始下载数据集${NC}"
    echo -e "${CYAN}========================================================================${NC}"
    
    # 创建主数据目录
    mkdir -p "$KAGGLE_DATA_DIR"
    
    # ========== 结构化数据 (CSV) ==========
    echo
    echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "${YELLOW}  结构化数据集 (CSV)${NC}"
    echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    
    download_dataset "jameslko/gun-violence-data" \
                     "$KAGGLE_DATA_DIR/structured_mb" \
                     "MB级 - 枪支暴力数据 (35 MB)"
    
    download_dataset "mrwellsdavid/unsw-nb15" \
                     "$KAGGLE_DATA_DIR/structured_gb" \
                     "GB级 - 网络安全数据 UNSW-NB15 (3.7 GB)"
    
    # 几十GB数据集 - 用户选择下载
    echo
    echo -e "${BLUE}────────────────────────────────────────────────────────────────────────${NC}"
    echo -e "${CYAN}📦 TensGB级 - 美国交通事故数据 (11 GB)${NC}"
    echo -e "${BLUE}────────────────────────────────────────────────────────────────────────${NC}"
    echo "   数据集: sobhanmoosavi/us-accidents"
    echo "   ⚠️  注意: 此数据集较大 (11 GB)，下载需要一定时间"
    read -p "   是否下载? (y/N): " download_large
    if [ "$download_large" = "y" ] || [ "$download_large" = "Y" ]; then
        download_dataset "sobhanmoosavi/us-accidents" \
                         "$KAGGLE_DATA_DIR/structured_tens_gb" \
                         "TensGB级 - 美国交通事故数据"
    else
        echo -e "   ${YELLOW}⊗ 跳过下载 (将使用模拟数据进行演示)${NC}"
        mkdir -p "$KAGGLE_DATA_DIR/structured_tens_gb"
    fi
    
    # ========== 半结构化数据 (JSON) ==========
    echo
    echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "${YELLOW}  半结构化数据集 (JSON)${NC}"
    echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    
    download_dataset "Cornell-University/arxiv" \
                     "$KAGGLE_DATA_DIR/semi_structured_mb" \
                     "MB级 - arXiv 论文元数据 (380 MB)"
    
    download_dataset "yelp-dataset/yelp-dataset" \
                     "$KAGGLE_DATA_DIR/semi_structured_gb" \
                     "GB级 - Yelp 商家数据 (4.37 GB)"
    
    # Reddit 数据集
    echo
    echo -e "${BLUE}────────────────────────────────────────────────────────────────────────${NC}"
    echo -e "${CYAN}📦 TensGB级 - Reddit 评论数据 (30 GB)${NC}"
    echo -e "${BLUE}────────────────────────────────────────────────────────────────────────${NC}"
    echo "   数据集: reddit/reddit-comments-may-2015"
    echo "   ⚠️  注意: 此数据集非常大 (30 GB)，下载需要较长时间"
    read -p "   是否下载? (y/N): " download_reddit
    if [ "$download_reddit" = "y" ] || [ "$download_reddit" = "Y" ]; then
        download_dataset "reddit/reddit-comments-may-2015" \
                         "$KAGGLE_DATA_DIR/semi_structured_tens_gb" \
                         "TensGB级 - Reddit 评论数据"
    else
        echo -e "   ${YELLOW}⊗ 跳过下载 (将使用模拟数据进行演示)${NC}"
        mkdir -p "$KAGGLE_DATA_DIR/semi_structured_tens_gb"
    fi
    
    # ========== 非结构化数据 (Text) ==========
    echo
    echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "${YELLOW}  非结构化数据集 (Text)${NC}"
    echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    
    download_dataset "lakshmi25npathi/imdb-dataset-of-50k-movie-reviews" \
                     "$KAGGLE_DATA_DIR/unstructured_mb" \
                     "MB级 - IMDB 电影评论 (66 MB)"
    
    download_dataset "eliasdabbas/web-server-access-logs" \
                     "$KAGGLE_DATA_DIR/unstructured_gb" \
                     "GB级 - Web服务器日志 (3.3 GB)"
    
    # Wikipedia 数据集
    echo
    echo -e "${BLUE}────────────────────────────────────────────────────────────────────────${NC}"
    echo -e "${CYAN}📦 TensGB级 - Wikipedia 文本数据 (20 GB)${NC}"
    echo -e "${BLUE}────────────────────────────────────────────────────────────────────────${NC}"
    echo "   数据集: jkkphys/english-wikipedia-articles-20170820-sqlite"
    echo "   ⚠️  注意: 此数据集非常大 (20 GB)，下载需要较长时间"
    read -p "   是否下载? (y/N): " download_wiki
    if [ "$download_wiki" = "y" ] || [ "$download_wiki" = "Y" ]; then
        download_dataset "jkkphys/english-wikipedia-articles-20170820-sqlite" \
                         "$KAGGLE_DATA_DIR/unstructured_tens_gb" \
                         "TensGB级 - Wikipedia 文本数据"
    else
        echo -e "   ${YELLOW}⊗ 跳过下载 (将使用模拟数据进行演示)${NC}"
        mkdir -p "$KAGGLE_DATA_DIR/unstructured_tens_gb"
    fi
    
    # 显示下载摘要
    echo
    echo -e "${GREEN}========================================================================${NC}"
    echo -e "${GREEN}  ✅ 下载完成!${NC}"
    echo -e "${GREEN}========================================================================${NC}"
    echo
    echo "数据集存储位置: $KAGGLE_DATA_DIR/"
    echo
    echo "目录结构:"
    tree -L 2 "$KAGGLE_DATA_DIR" 2>/dev/null || find "$KAGGLE_DATA_DIR" -maxdepth 2 -type d | sed 's|[^/]*/| |g'
    echo
    echo -e "${CYAN}现在可以运行测试系统: ./start.sh${NC}"
    echo
}

# 运行主函数
main

exit 0
