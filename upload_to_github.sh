#!/bin/bash

# GitHub 快速上传脚本
# 用于将 Hybrid Data Processing Framework 上传到 GitHub

set -e

echo "======================================"
echo "GitHub 上传脚本"
echo "======================================"
echo ""

# 检查是否已经初始化 Git
if [ ! -d ".git" ]; then
    echo "✓ 初始化 Git 仓库..."
    git init
    echo ""
else
    echo "✓ Git 仓库已存在"
    echo ""
fi

# 检查 Git 配置
echo "检查 Git 配置..."
if ! git config user.name > /dev/null 2>&1; then
    echo "⚠️  请配置你的 Git 用户名："
    read -p "输入你的 GitHub 用户名: " username
    git config user.name "$username"
fi

if ! git config user.email > /dev/null 2>&1; then
    echo "⚠️  请配置你的 Git 邮箱："
    read -p "输入你的 GitHub 邮箱: " email
    git config user.email "$email"
fi

echo "✓ Git 用户: $(git config user.name) <$(git config user.email)>"
echo ""

# 显示将要提交的文件状态
echo "检查将要上传的文件..."
echo "----------------------------------------"
git add -n .
echo "----------------------------------------"
echo ""

# 确认是否继续
read -p "是否继续上传？(y/n) " -n 1 -r
echo ""
if [[ ! $REPLY =~ ^[Yy]$ ]]; then
    echo "已取消上传"
    exit 1
fi

# 添加文件到暂存区
echo "✓ 添加文件到暂存区..."
git add .
echo ""

# 显示状态
echo "Git 状态："
git status --short
echo ""

# 创建提交
echo "创建提交..."
COMMIT_MSG="Initial commit: Hybrid Data Processing Framework

- Apache Spark and Flink integration
- Intelligent workload classification
- Rule-based engine selection
- Data format conversion (CSV ↔ JSON)
- Real-time job monitoring
- Comprehensive documentation
"

git commit -m "$COMMIT_MSG"
echo "✓ 提交成功"
echo ""

# 询问远程仓库地址
echo "======================================"
echo "配置远程仓库"
echo "======================================"
echo ""
echo "请先在 GitHub 上创建一个新仓库："
echo "  1. 访问 https://github.com/new"
echo "  2. 仓库名称: hybrid-data-processing-framework"
echo "  3. 选择 Public 或 Private"
echo "  4. 不要勾选 'Initialize this repository with a README'"
echo "  5. 点击 'Create repository'"
echo ""

read -p "输入你的 GitHub 用户名: " HLHHYB
REPO_URL="https://github.com/${HLHHYB}/hybrid-data-processing-framework.git"

echo ""
echo "将使用仓库地址: $REPO_URL"
echo ""
read -p "确认正确？(y/n) " -n 1 -r
echo ""
if [[ ! $REPLY =~ ^[Yy]$ ]]; then
    read -p "请输入完整的仓库地址: " REPO_URL
fi

# 检查是否已有远程仓库
if git remote | grep -q "^origin$"; then
    echo "✓ 移除旧的远程仓库配置..."
    git remote remove origin
fi

echo "✓ 添加远程仓库..."
git remote add origin "$REPO_URL"
echo ""

# 推送到 GitHub
echo "======================================"
echo "推送到 GitHub"
echo "======================================"
echo ""
echo "准备推送到 $REPO_URL"
echo ""

# 设置默认分支为 main
git branch -M main

echo "开始推送..."
if git push -u origin main; then
    echo ""
    echo "======================================"
    echo "✅ 上传成功！"
    echo "======================================"
    echo ""
    echo "你的项目现在可以在以下地址访问："
    echo "https://github.com/${github_user}/hybrid-data-processing-framework"
    echo ""
    echo "建议后续操作："
    echo "  1. 在 GitHub 上添加项目描述和标签"
    echo "  2. 添加 LICENSE 文件"
    echo "  3. 启用 GitHub Pages（如果需要）"
    echo ""
else
    echo ""
    echo "======================================"
    echo "❌ 推送失败"
    echo "======================================"
    echo ""
    echo "可能的原因："
    echo "  1. 需要认证 - 使用 Personal Access Token 而不是密码"
    echo "  2. 仓库地址不正确"
    echo "  3. 网络问题"
    echo ""
    echo "获取 Personal Access Token："
    echo "  1. 访问 https://github.com/settings/tokens"
    echo "  2. 点击 'Generate new token (classic)'"
    echo "  3. 选择 'repo' 权限"
    echo "  4. 生成后复制 token"
    echo "  5. 重新运行此脚本，使用 token 作为密码"
    echo ""
    echo "或者使用 SSH："
    echo "  git remote set-url origin git@github.com:${github_user}/hybrid-data-processing-framework.git"
    echo "  git push -u origin main"
    echo ""
    exit 1
fi

