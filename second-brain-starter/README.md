# 第二の脳 スターター vault (Claude Code × Obsidian)

## セットアップ
1. このフォルダごと、手元の好きな場所へコピー(例: `~/MyBrain`)
2. Obsidian で「フォルダを vault として開く」
3. 設定 → コアプラグイン → テンプレートを有効化し、テンプレートフォルダを `Templates` に
4. ターミナルで `cd ~/MyBrain && git init && claude`
5. `CLAUDE.md` の「私について」を自分用に書き換える

## 使い方
| コマンド | 内容 |
|---|---|
| `/daily` | 今日のデイリーノートを作成(予定・未完了タスクを引き継ぎ) |
| `/digest <URL/PDF>` | 記事・動画・SNS・PDF を要約して保存 |
| `/meeting` | Fireflies の会議録をノート化 |
| `/mail` | Gmail の重要メールを要点だけ Inbox へ |
| `/invest <対象と内容>` | 投資の判断・情報を投資ノートに記録(売買推奨なし) |
| `/invest-review` | 投資の月次レビューを作成 |
| `/apr-log <日付/数値/画像>` | APR分配の日次記録を作成(通知は送らない) |
| `/apr-month` | APR分配の月次まとめを作成 |
| `/clip` | Web Clipper で溜めたクリップを分類・要約・リンク(`Clipper/README.md` 参照) |
| `/inbox` | Inbox の分類を提案(承認後に移動) |
| `/connect <ノート>` | 関連ノートへのリンクを提案 |
| `/ask <質問>` | vault のノートだけを根拠に回答 |
| `/weekly` | 週次レビューを作成 |

## 日々の流れ
- 朝: `/daily`
- 日中: 気になったURLは `/digest`、会議後は `/meeting`
- 夜〜週末: `/inbox` で整理、週1で `/weekly`

## 外部サービス連携
Gmail / Google Calendar / Fireflies は、Claude の「コネクタ」を有効にしたアカウントで Claude Code を使えば `/mail` `/daily` `/meeting` から呼べます。未接続なら該当コマンドが使えない旨を返すので、先に claude.ai の設定でコネクタを接続してください。

## Web取得 (Firecrawl)
`/digest` と `/clip` の Web ページ取得に [Firecrawl](https://github.com/firecrawl/firecrawl-mcp-server) の MCP サーバーを使います。設定は `.mcp.json` に入っています(隠しファイルなので、コピー漏れに注意)。

1. vault のフォルダで `claude` を起動し、`firecrawl` MCP サーバーの使用を承認する
2. `/mcp` で `firecrawl` が接続済みになっていることを確認する

- APIキーなしで使える: `firecrawl_scrape` / `firecrawl_search` / `firecrawl_parse`(回数制限あり。1日の上限に達するとエラーになり、`/digest` は通常の Web 取得に切り替える)
- `crawl` や `map` などを使う場合や制限を上げる場合は APIキーが必要。`.mcp.json` の `firecrawl` に次の `headers` を追加し、`claude` を起動する前に環境変数 `FIRECRAWL_API_KEY` を設定する(キーをファイルに直接書かない)

```json
"firecrawl": {
  "type": "http",
  "url": "https://mcp.firecrawl.dev/v2/mcp",
  "headers": { "Authorization": "Bearer ${FIRECRAWL_API_KEY}" }
}
```

- すでに vault をコピー済みの場合: `.mcp.json` と `.claude/commands/` の `digest.md` `clip.md` をコピーし、`CLAUDE.md` は「Web取得 (Firecrawl)」の節だけ追記する(書き換えた「私について」を上書きしないため)

## おすすめプラグイン(任意)
Dataview(一覧表示)/ Templater(高度なテンプレート)/ Obsidian Git(自動バックアップ)/ Web Clipper(ブラウザからInboxへ保存)

## 安全運用
- vault は必ず git 管理(Claude の編集を差分で確認・巻き戻しできる)
- 機微情報(口座・パスワード等)は書かない。クラウド同期やコネクタ経由の情報の扱いに注意
