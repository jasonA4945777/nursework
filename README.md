# nursework
自動排班

- 網站：`index.html`（單一檔案），由 Cloudflare Workers 從 `main` 分支自動部署（設定見 `wrangler.jsonc`）
- 資料：存放於 Firebase Firestore（專案 `nurse-work`）
- 若 Cloudflare 沒有自動部署（main 的 commit 沒有「Workers Builds」檢查），到 Cloudflare 後台對 `nursework` 重新部署
