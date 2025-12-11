#!/bin/bash

# 交互式 Kaggle 测试系统
# 使用命令行参数方式避免 SBT 输入限制

set -e

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

echo -e "${CYAN}========================================================================"
echo -e "  🎯 Kaggle 数据集智能引擎选择系统"
echo -e "========================================================================${NC}"
echo

# 步骤1: 选择数据类型
echo -e "${BLUE}════════════════════════════════════════════════════════════════════════"
echo -e "  步骤 1/2: 选择数据格式"
echo -e "════════════════════════════════════════════════════════════════════════${NC}"
echo
echo "  1. 📊 结构化数据 (Structured) - CSV 格式，表格数据"
echo "  2. 📋 半结构化数据 (Semi-Structured) - JSON 格式，嵌套数据"
echo "  3. 📝 非结构化数据 (Unstructured) - 文本格式，日志数据"
echo
read -p "请输入选项 (1-3): " data_type_choice

case $data_type_choice in
  1) data_type="structured" ;;
  2) data_type="semi-structured" ;;
  3) data_type="unstructured" ;;
  *) 
    echo -e "${RED}❌ 无效选项${NC}"
    exit 1
    ;;
esac

echo

# 步骤2: 选择数据规模
echo -e "${BLUE}════════════════════════════════════════════════════════════════════════"
echo -e "  步骤 2/2: 选择数据规模"
echo -e "════════════════════════════════════════════════════════════════════════${NC}"
echo
echo "  1. 💾 MB 级 (100-500 MB) - 快速测试"
echo "  2. 💿 GB 级 (1-5 GB) - 中等规模"
echo "  3. 🗄️  几十 GB 级 (10-50 GB) - 大规模数据"
echo
read -p "请输入选项 (1-3): " size_choice

case $size_choice in
  1) size="MB" ;;
  2) size="GB" ;;
  3) size="TensGB" ;;
  *) 
    echo -e "${RED}❌ 无效选项${NC}"
    exit 1
    ;;
esac

echo
echo -e "${GREEN}✅ 已选择: ${data_type} 数据, ${size} 规模${NC}"
echo
echo -e "${YELLOW}⏳ 正在启动处理系统...${NC}"
echo

# 运行 SBT 命令
cd "$(dirname "$0")/.."
sbt "runMain com.framework.KaggleComprehensiveTest $data_type $size"
