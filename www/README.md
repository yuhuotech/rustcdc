# RustCDC Official Website (`www/`)

RustCDC 官方网站源码，基于 **React 19 + TypeScript + Vite 6 + Tailwind CSS v4** 构建，独立于内嵌到 Rust 二进制的 `web/` 管理控制台。

## 核心特性

- **中英文双语实时切换**：支持 URL 参数 `?lang=zh|en`、本地持久化与浏览器语言自动识别。
- **自动 / 浅色 / 深色三态主题**：支持跟随操作系统 `prefers-color-scheme` 实时联动切换，首屏同步注入防闪烁脚本（零 FOUC）。
- **动态最新版本号**：构建期自动从 Git Tag 或根目录 `Cargo.toml` 读取基准版本，运行期实时请求 GitHub Releases API（无正式 Release 时自动回退最新 Tag）动态更新 Logo 徽章、Hero 版本标签与各平台下载包名。
- **开箱支持 Vercel 自动部署**：同时提供 `www/vercel.json` 与仓库根目录 `vercel.json`。

## 本地开发与验证

```bash
cd www
npm ci
npm run dev            # 本地预览 http://localhost:4321
npm run test:coverage  # 运行单元测试与覆盖率报告（阈值 >= 85%）
npm run build          # 类型检查 + 生产构建到 www/dist
```

## Vercel 自动部署

将仓库导入 [Vercel](https://vercel.com/new) 后，以下两种方式均可实现 `main` 分支自动生产部署与 PR 自动预览部署：

1. **推荐方式**：在 Vercel Project Settings 中将 **Root Directory** 设为 `www`，Vercel 会自动识别 `www/vercel.json`（Framework: Vite, Output: `dist`）。
2. **零配置方式**：保持 Root Directory 为仓库根目录 `.`，仓库根目录的 `vercel.json` 会自动执行 `npm --prefix www run build` 并发布 `www/dist`。

可选环境变量：
- `VITE_GITHUB_REPO`：默认 `yuhuotech/rustcdc`，Fork 仓库可覆盖以指向自定义 Releases 源。
- `VITE_APP_VERSION`：可选，覆盖构建期基准版本号。
