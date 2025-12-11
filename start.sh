#!/bin/bash

# ========================================================================
# 混合数据处理框架 - 启动脚本
# ========================================================================

set -e

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

clear

echo "========================================================================"
echo "🎯 Kaggle 数据集智能引擎选择系统"
echo "========================================================================"
echo ""
echo "1. 🚀 运行完整测试系统 (主功能)"
echo "2. 📥 下载真实Kaggle数据集"
echo "3. 📊 生成论文测试报告 (全量测试)"
echo "4. 🔧 编译项目"
echo "0. 🧹 清理并编译"
echo "========================================================================"
echo ""

read -p "请选择 (0-4): " choice

case $choice in
    1)
        echo -e "${GREEN}🎯 启动完整交互式测试系统...${NC}"
        echo ""
        echo "📋 系统功能:"
        echo "  ✓ 选择数据类型（结构化/半结构化/非结构化）"
        echo "  ✓ 选择数据规模（MB/GB/几十GB）"
        echo "  ✓ 自动使用Kaggle真实数据集"
        echo "  ✓ 智能分析并选择 Spark 或 Flink"
        echo "  ✓ 显示详细的决策理由和参数"
        echo "  ✓ 执行处理并展示完整结果"
        echo ""
        ./scripts/interactive_test.sh
        ;;
    2)
        echo -e "${YELLOW}▶ 下载真实Kaggle数据集...${NC}"
        chmod +x scripts/download_real_kaggle_data.sh
        ./scripts/download_real_kaggle_data.sh
        ;;
    3)
        echo -e "${GREEN}📊 启动全量测试并生成论文报告...${NC}"
        echo "此过程将自动检查数据、运行所有9个测试场景并生成详细报告。"
        chmod +x scripts/prepare_paper_data.sh
        ./scripts/prepare_paper_data.sh
        sbt "runMain com.framework.KaggleBatchTest"
        ;;
    4)
        echo -e "${YELLOW}▶ 编译项目...${NC}"
        sbt compile
        ;;
    0)
        echo -e "${YELLOW}▶ 清理并重新编译...${NC}"
        sbt clean compile
        ;;
    *)
        echo -e "${RED}无效选项${NC}"
        exit 1
        ;;
esac

echo ""
echo -e "${GREEN}✅ 完成${NC}"
echo ""

read -p "按回车退出..."
