# GitHub 上传指南

## 步骤 1: 初始化 Git 仓库

在项目根目录下运行以下命令：

```bash
cd /Users/hlhhyb/hybrid-data-processing-framework
git init
```

## 步骤 2: 配置 Git 用户信息（如果还没配置）

```bash
git config --global user.name "你的GitHub用户名"
git config --global user.email "你的GitHub邮箱"
```

## 步骤 3: 添加文件到暂存区

```bash
git add .
```

## 步骤 4: 创建第一次提交

```bash
git commit -m "Initial commit: Hybrid Data Processing Framework"
```

## 步骤 5: 在 GitHub 上创建新仓库

1. 访问 https://github.com/new
2. 填写仓库名称，例如: `hybrid-data-processing-framework`
3. 选择仓库可见性（Public 或 Private）
4. **不要**勾选 "Initialize this repository with a README"（因为我们已经有了）
5. 点击 "Create repository"

## 步骤 6: 添加远程仓库并推送

创建仓库后，GitHub 会显示命令。运行以下命令（替换为你的 GitHub 用户名）：

```bash
git remote add origin https://github.com/你的用户名/hybrid-data-processing-framework.git
git branch -M main
git push -u origin main
```

或者如果你使用 SSH：

```bash
git remote add origin git@github.com:你的用户名/hybrid-data-processing-framework.git
git branch -M main
git push -u origin main
```

## 步骤 7: 验证上传成功

访问你的 GitHub 仓库页面，确认所有文件已成功上传。

---

## 快速命令汇总

```bash
# 1. 初始化仓库
git init

# 2. 添加所有文件
git add .

# 3. 提交
git commit -m "Initial commit: Hybrid Data Processing Framework"

# 4. 添加远程仓库（替换用户名）
git remote add origin https://github.com/你的用户名/hybrid-data-processing-framework.git

# 5. 推送到 GitHub
git branch -M main
git push -u origin main
```

---

## 注意事项

### ✅ 已经配置好的 .gitignore

项目已经包含了 `.gitignore` 文件，会自动排除以下内容：
- 编译产物 (`target/`)
- IDE 配置文件 (`.idea/`, `.vscode/`)
- 日志文件
- **敏感信息**（`kaggle.json` 等）
- 临时文件
- 输出目录

### ⚠️ 敏感文件检查

在上传前，请确认以下文件不会被上传（已在 .gitignore 中）：
- `kaggle.json` - Kaggle API 密钥
- `.env` - 环境变量文件
- `*.pem`, `*.key` - 密钥文件

你可以运行以下命令检查哪些文件会被提交：

```bash
git status
```

### 📦 大文件处理

如果你的 `datasets/` 目录包含大文件（超过 100MB），建议：

1. **方案一**：将 `datasets/` 添加到 `.gitignore`（推荐）
   ```bash
   echo "datasets/" >> .gitignore
   ```

2. **方案二**：使用 Git LFS（Large File Storage）
   ```bash
   git lfs install
   git lfs track "datasets/**/*.csv"
   git lfs track "datasets/**/*.json"
   git add .gitattributes
   ```

---

## 后续更新

当你修改代码后，使用以下命令更新 GitHub：

```bash
# 1. 查看修改的文件
git status

# 2. 添加修改的文件
git add .

# 3. 提交修改
git commit -m "描述你的修改"

# 4. 推送到 GitHub
git push
```

---

## 常见问题

### 问题 1: 推送时要求输入用户名和密码

从 2021 年开始，GitHub 不再支持密码认证。你需要：
- 使用 Personal Access Token（个人访问令牌）
- 或者配置 SSH 密钥

**创建 Personal Access Token：**
1. 访问 https://github.com/settings/tokens
2. 点击 "Generate new token (classic)"
3. 选择权限（至少需要 `repo`）
4. 生成后复制 token（只显示一次）
5. 推送时使用 token 作为密码

### 问题 2: 文件太大无法上传

GitHub 单个文件限制为 100MB。如果遇到此问题：
- 将大文件添加到 `.gitignore`
- 或使用 Git LFS

### 问题 3: 已经创建了带 README 的仓库

如果你在 GitHub 上已经创建了带 README 的仓库，需要先拉取：

```bash
git pull origin main --allow-unrelated-histories
git push -u origin main
```

---

## 推荐的仓库设置

### 添加仓库描述

在 GitHub 仓库页面，点击 "About" 右边的齿轮图标，添加：
- **Description**: "A hybrid data processing framework integrating Apache Spark and Apache Flink"
- **Website**: 你的项目文档链接（如果有）
- **Topics**: `scala`, `spark`, `flink`, `data-processing`, `big-data`

### 添加 License

如果是开源项目，建议添加 License：
- MIT License（最宽松）
- Apache License 2.0
- GPL v3（要求衍生作品开源）

---

## 完成！

上传完成后，你的项目将在：
`https://github.com/你的用户名/hybrid-data-processing-framework`

记得在项目页面添加详细的描述和标签，让其他人更容易发现你的项目！

