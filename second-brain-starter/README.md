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
`/digest` と `/clip` の Web ページ取得に [Firecrawl](https://github.com/firecrawl/firecrawl-mcp-server) の MCP サーバーを、無料プランの APIキーで使います。

1. [firecrawl.dev](https://firecrawl.dev) で APIキーを取得する。**支払いカードは登録しない**
2. `claude` を起動する前に、同じターミナルで環境変数を設定する(キーはファイルに書かない)

```bash
export FIRECRAWL_API_KEY=fc-YOUR_API_KEY
```

Windows の PowerShell の場合:

```powershell
$env:FIRECRAWL_API_KEY="fc-YOUR_API_KEY"
```

3. vault のフォルダで `claude` を起動し、`firecrawl` MCP サーバーの使用を承認する
4. `/mcp` で `firecrawl` が接続済みになっていることを確認する

無料プランの条件([billing](https://github.com/firecrawl/firecrawl-docs/blob/main/billing.mdx) 2026-12 時点):

- 月1,000クレジット。繰り越しなし。scrape は1ページ1、search は10件で2
- scrape / search はそれぞれ1分10回まで
- カード未登録なら、使い切ると HTTP 402 で止まり、課金されない

無料枠内に収めるため、`CLAUDE.md` で使い方を制限し、`.claude/settings.json` で crawl / interact / monitor と外部データ系のツールを拒否しています。残りは「Firecrawl の残クレジットを確認して」で確認できます。

- すでに vault をコピー済みの場合: `.mcp.json`、`.claude/settings.json`(既にあれば `permissions.deny` を追記)、`.claude/commands/` の `digest.md` `clip.md` をコピーし、`CLAUDE.md` は「Web取得 (Firecrawl)」の節だけ反映する

## おすすめプラグイン(任意)
Dataview(一覧表示)/ Templater(高度なテンプレート)/ Obsidian Git(自動バックアップ)/ Web Clipper(ブラウザからInboxへ保存)

## 安全運用
- vault は必ず git 管理(Claude の編集を差分で確認・巻き戻しできる)
- 機微情報(口座・パスワード等)は書かない。クラウド同期やコネクタ経由の情報の扱いに注意
